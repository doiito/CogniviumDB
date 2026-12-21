use super::super::accumulator::Accumulator;
use super::*;

fn posting(i: usize) -> PagedWeightedPosting {
    PagedWeightedPosting {
        resource_id: ResourceId::parse(format!("tenant-case-{i:032x}")).unwrap(),
        source_commit: CommitSeq(7),
        weight: 1. + (i % 43) as f32 * 0.2,
    }
}

fn accumulate(
    runs: Vec<Vec<PagedWeightedPosting>>,
    unmasked: bool,
    cap: u64,
    slot: u32,
) -> Accumulator {
    let mut scores = Accumulator::default();
    for run in runs {
        let mut term = scores.begin_term(run.len() as u32, cap, unmasked, slot);
        for row in run {
            term.add(row, 1.1).unwrap();
        }
    }
    scores
}

fn list(ids: impl Iterator<Item = usize>) -> Vec<PagedWeightedPosting> {
    ids.map(posting).collect()
}

fn reference(runs: Vec<Vec<PagedWeightedPosting>>, cap: u64) -> Scores {
    let mut scores = Scores::new();
    for row in runs.into_iter().flatten() {
        accumulate_posting(&mut scores, row, 1.1, cap).unwrap();
    }
    scores
}

#[test]
fn frequent_and_sparse_terms_merge_in_id_order_with_exact_contributions() {
    for count in [511, 512, 513, 4096] {
        let input = vec![
            list((0..count * 2).step_by(109)),
            list((0..count * 2).step_by(2)),
            list((0..count * 2).step_by(3)),
            list((0..count * 2).step_by(71)),
            list((0..count * 2).step_by(2)),
        ];
        let cap = (count * 2 + 5) as u64;
        let mut expected = reference(input.clone(), cap);
        for i in [count * 2 + 1, 2, 1, 0, 66] {
            accumulate_overlay(&mut expected, &posting(i), 1e-7, cap).unwrap();
        }
        for (unmasked, slot) in [(true, 256), (false, 256), (true, 1)] {
            let mut scores = accumulate(input.clone(), unmasked, cap, slot);
            for i in [count * 2 + 1, 2, 1, 0, 66] {
                scores.overlay(&posting(i), 1e-7, cap).unwrap();
            }
            assert_eq!(scores.len(), expected.len());
            assert_eq!(
                scores.into_iter().collect::<Vec<_>>(),
                expected.clone().into_iter().collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn mixed_rows_reach_filters_once_in_order_before_top_k() {
    #[derive(Default)]
    struct Filter(Vec<ResourceId>);
    impl cognivium_index_api::CandidateEligibility for Filter {
        fn allows(
            &mut self,
            _: &TenantId,
            id: &ResourceId,
            b: &mut ResourceBudget,
        ) -> Result<bool> {
            b.consume_candidates(1)?;
            self.0.push(id.clone());
            Ok(self.0.len() % 11 == 2)
        }
    }
    let runs = vec![
        list((0..1700).step_by(23)),
        list((0..1600).step_by(2)),
        list((0..1600).step_by(7)),
    ];
    let original = reference(runs.clone(), 2000);
    let expected: Vec<_> = original.keys().cloned().collect();
    let ordered = accumulate(runs, true, 2000, 256);
    let mut first = Filter::default();
    let mut second = Filter::default();
    let tenant = TenantId::parse("a").unwrap();
    let mut old_budget = budget(2000);
    let mut new_budget = budget(2000);
    let old = rank::select_hits(original, 8, &tenant, Some(&mut first), &mut old_budget).unwrap();
    let new = rank::select_hits(ordered, 8, &tenant, Some(&mut second), &mut new_budget).unwrap();
    assert_eq!(first.0, expected);
    assert_eq!(first.0, second.0);
    assert_eq!(old, new);
    assert_eq!(
        old_budget.remaining_candidates(),
        new_budget.remaining_candidates()
    );
}

#[test]
fn full_and_damaged_extents_preserve_admission_and_commit_errors() {
    let mut scores = Accumulator::default();
    {
        let mut term = scores.begin_term(512, 512, true, 256);
        for id in 0..512 {
            term.add(posting(id), 0.5).unwrap();
        }
        assert_eq!(
            term.add(posting(512), 1.).unwrap_err().code,
            "PAGED_SPARSE_CORRUPT"
        );
    }
    let mut conflict = posting(10);
    conflict.source_commit = CommitSeq(9);
    assert_eq!(
        scores
            .begin_term(1, 512, true, 256)
            .add(conflict, 1.)
            .unwrap_err()
            .code,
        "PAGED_SPARSE_CORRUPT"
    );
    scores
        .begin_term(1, 512, true, 256)
        .add(posting(5), 0.5)
        .unwrap();
    scores.overlay(&posting(511), 1., 512).unwrap();
    assert_eq!(
        scores.overlay(&posting(514), 1., 512).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(
        scores
            .begin_term(1, 512, true, 256)
            .add(posting(513), 1.)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(scores.len(), 512);
    let mut tight = Accumulator::default();
    let mut term = tight.begin_term(512, 1, true, 256);
    term.add(posting(1), 1.).unwrap();
    assert_eq!(
        term.add(posting(2), 1.).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
#[ignore = "release-only ordered and tree accumulation with identical output"]
fn ordered_score_release_comparison() {
    use std::{hint::black_box, time::Instant};
    assert!(!black_box(cfg!(debug_assertions)));
    for (count, repeats, scattered) in [
        (64, 2, 0),
        (10000, 1, 0),
        (6000, 1, 29),
        (8192, 8, 53),
        (8192, 2, 2048),
    ] {
        let mut input = vec![list((0..scattered).map(|i| i * 3))];
        input.extend((0..repeats).map(|round| list((0..count).map(|i| i * 2 + round % 2))));
        let mut samples = [Vec::new(), Vec::new()];
        let cap = 100000;
        let mut digest = None;
        for round in 0..13 {
            for variant in [round % 2, 1 - round % 2] {
                let runs = black_box(input.clone());
                let start = Instant::now();
                let out = if variant == 0 {
                    reference(runs, cap).into_iter().collect::<Vec<_>>()
                } else {
                    accumulate(runs, true, cap, 256)
                        .into_iter()
                        .collect::<Vec<_>>()
                };
                let elapsed = start.elapsed().as_nanos();
                if round != 0 {
                    samples[variant].push(elapsed);
                }
                let mut hash = blake3::Hasher::new();
                for (id, (score, seq)) in black_box(out) {
                    hash.update(id.as_str().as_bytes());
                    hash.update(&score.to_bits().to_le_bytes());
                    hash.update(&seq.0.to_le_bytes());
                }
                let value = hash.finalize();
                assert_eq!(digest.get_or_insert(value), &value);
            }
        }
        eprintln!(
            "ordered count={count} repeats={repeats} scattered={scattered} digest={} tree={:?} contiguous={:?}",
            digest.unwrap(),
            samples[0],
            samples[1]
        );
    }
}
