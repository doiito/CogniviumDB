use super::*;
use SparseRankMode::{Auto, BlockMaxWand, Exhaustive, MaxScore};
use cognivium_index_api::{
    CandidateEligibility,
    sparse::{SparseIndexQuery, SparseRankMode},
};
use prepared::Table;

fn open(values: Vec<SparseDocument>) -> PagedSparseBase {
    let a = build_buffered_sparse_artifact(
        &identity(),
        Digest::blake3(b"config"),
        CommitSeq(10),
        &values,
        build_limits(),
    )
    .unwrap();
    PagedSparseBase::open(
        SparseArtifactSources {
            meta: range_file(a.meta),
            terms: range_file(a.term_directory),
            postings: range_file(a.postings),
            documents: range_file(a.documents),
        },
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        PagedSparseQueryMemory::isolated(8 * 1024 * 1024),
        &mut budget(10000),
    )
    .unwrap()
}

// A separate generated in-memory workload. Product limits and named gates
// stay unchanged. The preparation and search calls each use the same work,
// I/O and deadline budget. Rotate order so every engine runs in every slot.
#[test]
#[ignore = "release-only prepared sparse comparison"]
fn prepared_rank_release_timings() {
    use std::time::Instant;
    assert!(!std::hint::black_box(cfg!(debug_assertions)));
    const COUNT: usize = 8192;
    let source = || {
        ResourceBudget::new(
            100_000,
            64 * 1024 * 1024,
            Deadline::after(Duration::from_secs(1)),
        )
    };
    for (skew, localized, expected) in [
        (false, false, Exhaustive),
        (true, false, MaxScore),
        (false, true, BlockMaxWand),
    ] {
        let values = (0..COUNT)
            .map(|i| {
                let mut v = Vec::new();
                for term in 0..8 {
                    if term == 0 || (i + term * 17) % 3 != 0 {
                        let w = 1. + ((i * 153 + term * 389 + i * term * 191) % 233) as f32 / 128.;
                        let w = if localized && term == 0 && i % 256 == 0 {
                            1000. + (i % 5) as f32
                        } else {
                            w
                        };
                        v.push((term as u32, w));
                    }
                }
                if i % 256 == 0 || i == COUNT - 1 {
                    v.push((8, if skew { 1000. + (i % 5) as f32 } else { 1. }));
                }
                document("a", &format!("row-{i:05}"), &v)
            })
            .collect::<Vec<_>>();
        let mut build = build_limits();
        build.documents.maximum_entries = COUNT as u64;
        build.documents.leaf_page_bytes = 16 * 1024;
        build.documents.maximum_total_sparse_entries = 100_000;
        build.meta.maximum_documents = COUNT as u64;
        build.meta.maximum_postings = 100_000;
        build.meta.maximum_binary_file_bytes = 8 * 1024 * 1024;
        build.postings.maximum_total_postings = 100_000;
        build.postings.maximum_postings_bytes = 8 * 1024 * 1024;
        build.postings.page.maximum_page_bytes = 16 * 1024;
        build.postings.page.maximum_records = 512;
        let a = build_buffered_sparse_artifact(
            &identity(),
            Digest::blake3(b"config"),
            CommitSeq(10),
            &values,
            build,
        )
        .unwrap();
        let mut limits = query_limits();
        limits.documents = build.documents;
        limits.meta = build.meta;
        limits.postings.page = build.postings.page;
        limits.postings.maximum_postings = COUNT as u32;
        limits.maximum_query_candidates = COUNT as u64;
        limits.maximum_query_io_bytes = 64 * 1024 * 1024;
        let base = PagedSparseBase::open(
            SparseArtifactSources {
                meta: range_file(a.meta),
                terms: range_file(a.term_directory),
                postings: range_file(a.postings),
                documents: range_file(a.documents),
            },
            &identity(),
            &Digest::blake3(b"config"),
            CommitSeq(10),
            limits,
            PagedSparseQueryMemory::isolated(64 * 1024 * 1024),
            &mut source(),
        )
        .unwrap();
        let mut q = query(&(0..9).map(|i| (i, 1. + i as f32 / 9.)).collect::<Vec<_>>());
        q.limit = 10;
        let mut funding = source();
        let begin = Instant::now();
        let table = base
            .prepare_terms(&q, &BTreeSet::new(), &BTreeMap::new(), &mut funding)
            .unwrap();
        let prepare_us = begin.elapsed().as_micros();
        let reference = base
            .search(&q.tenant, &q.embedding, 10, q.snapshot, &mut source())
            .unwrap();
        let mut timings: [Vec<u128>; 5] = std::array::from_fn(|_| Vec::new());
        let mut counters = [(0, 0, 0); 5];
        for r in 0..13 {
            for j in 0..5 {
                let variant = (j + r) % 5;
                let mut b = source();
                let start = Instant::now();
                let hits = if variant == 0 {
                    base.search(
                        &q.tenant,
                        &q.embedding,
                        q.limit as usize,
                        q.snapshot,
                        &mut b,
                    )
                    .unwrap()
                } else {
                    let mode = [Exhaustive, MaxScore, BlockMaxWand, Auto][variant - 1];
                    let (hits, s) = table.search(&base, &q, mode, None, &mut b).unwrap();
                    if mode == Auto {
                        assert_eq!(s.mode, expected);
                    }
                    counters[variant] = (s.scored, s.contributions, s.skipped_blocks);
                    hits
                };
                let nanos = start.elapsed().as_nanos();
                if r != 0 {
                    timings[variant].push(nanos);
                }
                assert_eq!(hits, reference);
                assert_eq!(100_000 - b.remaining_candidates(), COUNT);
            }
        }
        let mut digest = blake3::Hasher::new();
        for row in &reference {
            digest.update(row.resource_id.as_str().as_bytes());
            digest.update(&row.score.to_bits().to_le_bytes());
            digest.update(&row.source_commit.0.to_le_bytes());
        }
        eprintln!(
            "RANK_AB skew={skew} localized={localized} auto={expected:?} prepare_us={prepare_us} retained={} prep_work={} prep_io={} digest={} counters={counters:?} ns={timings:?}",
            table.bytes(),
            100_000 - funding.remaining_candidates(),
            64 * 1024 * 1024 - funding.remaining_io_bytes(),
            digest.finalize()
        );
    }
}
fn query(entries: &[(u32, f32)]) -> SparseIndexQuery {
    SparseIndexQuery {
        tenant: TenantId::parse("a").unwrap(),
        embedding: embedding(entries),
        limit: 5,
        snapshot: CommitSeq(10),
    }
}
fn prepare(base: &PagedSparseBase, q: &SparseIndexQuery) -> Table {
    base.prepare_terms(q, &BTreeSet::new(), &BTreeMap::new(), &mut budget(10000))
        .unwrap()
}

#[test]
fn both_exact_strategies_skip_the_common_tail_without_losing_ties_or_late_winners() {
    for last in [1., 500.] {
        let docs = (0..99)
            .map(|i| {
                let mut values = vec![(1, if i == 98 { last } else { 1. })];
                if i < 10 {
                    values.push((2, 99.));
                }
                document("a", &format!("id-{i:03}"), &values)
            })
            .collect();
        let base = open(docs);
        let q = query(&[(1, 1.), (2, 1.)]);
        let expected = base
            .search(&q.tenant, &q.embedding, 5, q.snapshot, &mut budget(99))
            .unwrap();
        let t = prepare(&base, &q);
        for mode in [Exhaustive, MaxScore, BlockMaxWand, Auto] {
            let mut b = budget(99);
            let (hits, stats) = t.search(&base, &q, mode, None, &mut b).unwrap();
            assert_eq!(hits, expected);
            assert_eq!(b.remaining_candidates(), 0);
            assert_eq!(b.remaining_io_bytes(), budget(99).remaining_io_bytes());
            assert!(t.search(&base, &q, mode, None, &mut budget(98)).is_err());
            assert_eq!(stats.candidates, 99);
            assert_eq!(stats.accepted, 99);
            if mode == Auto {
                assert_eq!(stats.mode, Exhaustive);
            }
            if stats.mode == Exhaustive {
                assert_eq!(stats.scored, 99);
            } else if last == 1. {
                assert!(stats.skipped_blocks >= 1 && stats.scored <= 10, "{stats:?}");
            } else {
                assert_eq!(hits[0].resource_id.as_str(), "id-098");
            }
            eprintln!("tail={last} {stats:?}");
        }
        assert_eq!(base.query_memory.snapshot().memory.used, t.bytes());
        drop(t);
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}

struct Gate {
    seen: Vec<String>,
    step: usize,
    fail: bool,
}
impl Gate {
    fn new(step: usize) -> Self {
        Self {
            seen: Vec::new(),
            step,
            fail: false,
        }
    }
}
impl CandidateEligibility for Gate {
    fn allows(
        &mut self,
        tenant: &TenantId,
        id: &ResourceId,
        b: &mut ResourceBudget,
    ) -> Result<bool> {
        assert_eq!(tenant.as_str(), "a");
        b.consume_candidates(1)?;
        self.seen.push(id.as_str().into());
        if self.fail && self.seen.len() == 2 {
            return Err(StableError::new("LATE", "late filter error"));
        }
        Ok(self.seen.len().is_multiple_of(self.step))
    }
}

#[test]
fn varying_weights_masks_and_overlays_match_paged_scores_and_callback_order() {
    let docs = (0..94)
        .map(|i| {
            let mut values = vec![(0, 1.)];
            for term in 1..9 {
                let code = (i * 151 + term * 7919 + i * term * 131) % 197;
                if code % 3 != 0 {
                    values.push((
                        term,
                        if i % 7 == 0 {
                            f32::EPSILON / 2.
                        } else {
                            code as f32 / 7.
                        },
                    ));
                }
            }
            document("a", &format!("case-{i:03}"), &values)
        })
        .collect();
    let base = open(docs);
    let changed = BTreeSet::from([
        ResourceId::parse("case-000").unwrap(),
        ResourceId::parse("case-013").unwrap(),
    ]);
    let overlay = BTreeMap::from([(
        8,
        ["case-013", "late"]
            .map(|name| PagedWeightedPosting {
                resource_id: ResourceId::parse(name).unwrap(),
                source_commit: CommitSeq(11),
                weight: 123.,
            })
            .to_vec(),
    )]);
    let mut q = query(&(0..10).map(|t| (t, 1.)).collect::<Vec<_>>());
    q.snapshot = CommitSeq(11);
    let t = base
        .prepare_terms(&q, &changed, &overlay, &mut budget(1000))
        .unwrap();
    for seed in 0..12 {
        for entry in &mut q.embedding.entries {
            entry.weight = (((seed + 31) * 17 * (entry.term_id + 101)) % 73 + 1) as f32 / 11.;
        }
        for k in [1, 5, 32, 99] {
            q.limit = k;
            for step in [1, 3, 30, 110] {
                let mut old = Gate::new(step);
                let mut original = budget(500);
                let expected = base
                    .search_merged(
                        &q.tenant,
                        &q.embedding,
                        k as usize,
                        q.snapshot,
                        q.snapshot,
                        &changed,
                        &overlay,
                        Some(&mut old),
                        &mut original,
                    )
                    .unwrap();
                for mode in [Exhaustive, MaxScore, BlockMaxWand, Auto] {
                    let mut new = Gate::new(step);
                    let mut b = budget(500);
                    let (hits, _) = t.search(&base, &q, mode, Some(&mut new), &mut b).unwrap();
                    assert_eq!(hits, expected, "{mode:?} seed={seed} k={k} step={step}");
                    assert_eq!(old.seen, new.seen);
                    assert_eq!(original.remaining_candidates(), b.remaining_candidates());
                }
            }
        }
    }
    let mut bad = q.clone();
    bad.tenant = TenantId::parse("b").unwrap();
    assert!(
        t.search(&base, &bad, MaxScore, None, &mut budget(1000))
            .is_err()
    );
    bad = q.clone();
    bad.snapshot = CommitSeq(10);
    assert!(
        t.search(&base, &bad, MaxScore, None, &mut budget(1000))
            .is_err()
    );
    bad = q.clone();
    bad.embedding.entries[9].term_id = 10;
    assert!(
        t.search(&base, &bad, MaxScore, None, &mut budget(1000))
            .is_err()
    );
    assert!(
        base.prepare_terms(&q, &changed, &overlay, &mut budget(11))
            .is_err()
    );
    assert_eq!(base.query_memory.snapshot().memory.used, t.bytes());
}

#[test]
fn unsafe_numeric_bounds_force_full_validation_and_keep_late_filter_priority() {
    for weight in [f32::MAX, f32::MIN_POSITIVE] {
        let base = open(vec![
            document("a", "bad", &[(1, weight)]),
            document("a", "ok", &[(1, 1.)]),
        ]);
        let q = query(&[(1, weight)]);
        let t = prepare(&base, &q);
        for mode in [MaxScore, BlockMaxWand, Auto] {
            assert_eq!(
                t.search(&base, &q, mode, None, &mut budget(100))
                    .unwrap_err()
                    .code,
                "PAGED_SPARSE_CORRUPT"
            );
            let mut gate = Gate::new(1);
            gate.fail = true;
            assert_eq!(
                t.search(&base, &q, mode, Some(&mut gate), &mut budget(100))
                    .unwrap_err()
                    .code,
                "LATE"
            );
            let (hits, stats) = t
                .search(&base, &q, mode, Some(&mut Gate::new(2)), &mut budget(100))
                .unwrap();
            assert!(stats.numeric_fallback);
            assert_eq!(hits.len(), 1);
        }
    }
}
