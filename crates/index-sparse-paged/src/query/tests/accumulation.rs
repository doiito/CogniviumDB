use super::*;

fn posting(i: usize, weight: f32) -> PagedWeightedPosting {
    PagedWeightedPosting {
        resource_id: ResourceId::parse(format!("tenant-case-{i:032x}")).unwrap(),
        source_commit: CommitSeq(7),
        weight,
    }
}

#[test]
fn base_accumulator_takes_the_decoded_string_without_allocating_a_second_id() {
    let mut scores = BTreeMap::new();
    let item = posting(5, 1.);
    let original = item.resource_id.as_str().as_ptr();
    accumulate_posting(&mut scores, item, 2., 1).unwrap();
    let (id, &(score, commit)) = scores.first_key_value().unwrap();
    assert_eq!(id.as_str().as_ptr(), original);
    assert_eq!((score, commit), (2., CommitSeq(7)));
}

// Pre-1073 scoring loop. Kept for a same-binary comparison on identical inputs.
fn previous(
    scores: &mut BTreeMap<ResourceId, (f64, CommitSeq)>,
    posting: &PagedWeightedPosting,
    query_weight: f32,
    candidate_cap: u64,
) -> Result<()> {
    if !scores.contains_key(&posting.resource_id) && scores.len() as u64 >= candidate_cap {
        return Err(StableError::new(
            "BUDGET_EXCEEDED",
            "paged sparse candidate budget exceeded",
        ));
    }
    let contribution = f64::from(posting.weight) * f64::from(query_weight);
    let accumulated = scores
        .get(&posting.resource_id)
        .map_or(contribution, |(score, _)| *score + contribution);
    if !accumulated.is_finite() {
        return Err(corrupt("paged sparse score accumulation overflow"));
    }
    match scores.get_mut(&posting.resource_id) {
        Some((score, source_commit)) => {
            if *source_commit != posting.source_commit {
                return Err(corrupt("paged sparse document commit is inconsistent"));
            }
            *score = accumulated;
        }
        None => {
            scores.insert(
                posting.resource_id.clone(),
                (accumulated, posting.source_commit),
            );
        }
    }
    Ok(())
}

#[test]
fn owned_and_borrowed_match_previous_limits_bits_and_error_order() {
    for cap in [0, 1, 2, 32, 200] {
        let mut reference = Scores::new();
        let mut base = Scores::new();
        let mut delta = Scores::new();
        for i in 0..1650 {
            let mut item = posting(
                (i * 37) % 129,
                [1., f32::EPSILON / 2., f32::MAX, f32::MIN_POSITIVE, 1e-26][i % 5],
            );
            if i % 23 == 0 {
                item.source_commit = CommitSeq(10);
            }
            if i % 197 == 0 {
                item.weight = f32::INFINITY;
            }
            let weight = if i % 9 == 0 { f32::MAX } else { 0.3 };
            let expected = previous(&mut reference, &item, weight, cap);
            assert_eq!(accumulate_overlay(&mut delta, &item, weight, cap), expected);
            assert_eq!(accumulate_posting(&mut base, item, weight, cap), expected);
            if i % 129 == 0 || i == 1649 {
                assert_eq!(base, reference);
                assert_eq!(delta, reference);
            }
        }
    }
}

#[test]
#[ignore = "release-only A/B timing, uses 10 alternating samples"]
fn score_lookup_release_timing() {
    use std::hint::black_box;
    use std::time::Instant;
    assert!(!std::hint::black_box(cfg!(debug_assertions)));
    for (unique, repeats) in [(20_000, 1), (4096, 16)] {
        let source = (0..repeats)
            .flat_map(|step| (0..unique).map(move |i| posting(i, 1. + (step + i % 9) as f32)))
            .collect::<Vec<_>>();
        let mut samples = [Vec::new(), Vec::new()];
        let mut digest = None;
        for round in 0..11 {
            for variant in [round % 2, 1 - round % 2] {
                let input = black_box(source.clone());
                let mut scores = Scores::new();
                let start = Instant::now();
                if variant == 0 {
                    for item in input {
                        previous(&mut scores, &item, 1.1, unique as u64).unwrap();
                    }
                } else {
                    for item in input {
                        accumulate_posting(&mut scores, item, 1.1, unique as u64).unwrap();
                    }
                }
                let elapsed = start.elapsed().as_nanos();
                if round != 0 {
                    samples[variant].push(elapsed);
                }
                let mut hash = blake3::Hasher::new();
                assert_eq!(scores.len(), unique);
                for (key, (score, seq)) in black_box(scores) {
                    hash.update(key.as_str().as_bytes());
                    hash.update(&score.to_bits().to_le_bytes());
                    hash.update(&seq.0.to_le_bytes());
                }
                let result = hash.finalize();
                assert_eq!(digest.get_or_insert(result), &result);
            }
        }
        eprintln!(
            "score unique={unique} repeats={repeats} digest={} previous_ns={:?} owned_ns={:?}",
            digest.unwrap(),
            samples[0],
            samples[1]
        );
    }
}
