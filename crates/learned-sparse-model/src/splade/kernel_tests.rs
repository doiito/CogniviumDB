//! Legacy transform-first oracle and explicit CPU-only performance samples.
use super::*;
use cognivium_common::Deadline;
use std::hint::black_box;
use std::time::{Duration, Instant};

fn budget(count: usize) -> ResourceBudget {
    ResourceBudget::new(count, 0, Deadline::after(Duration::from_secs(600)))
}

// Intentionally retain the original scalar algorithm, not a call into the new kernel.
fn transform_first(
    logits: &[f32],
    masks: &[u8],
    plan: SpladePostprocessPlan,
    budget: &mut ResourceBudget,
) -> Result<Vec<SparseEntry>> {
    plan.validate()?;
    budget.check_deadline()?;
    let vocabulary = plan.vocabulary_size as usize;
    if logits.len() != plan.logit_count()?
        || masks.len() != plan.token_count as usize
        || masks.iter().any(|mask| !matches!(mask, 0 | 1))
    {
        return Err(postprocess_error("invalid oracle shape or mask"));
    }
    let mut pooled = vec![0.0_f32; vocabulary];
    for (&mask, row) in masks.iter().zip(logits.chunks_exact(vocabulary)) {
        budget.check_deadline()?;
        for (&logit, maximum) in row.iter().zip(&mut pooled) {
            if !logit.is_finite() {
                return Err(postprocess_error("nonfinite oracle logit"));
            }
            if mask == 1 {
                let weight = logit.max(0.0).ln_1p();
                if weight > *maximum {
                    *maximum = weight;
                }
            }
        }
    }
    let non_zero = pooled.iter().filter(|&&weight| weight > 0.0).count();
    if non_zero > plan.maximum_non_zero as usize {
        return Err(postprocess_error("oracle nonzero limit"));
    }
    budget.consume_candidates(non_zero)?;
    let mut output = Vec::with_capacity(non_zero);
    for (term, weight) in pooled.into_iter().enumerate() {
        if weight > 0.0 {
            output.push(SparseEntry {
                term_id: term as u32,
                weight,
            });
        }
    }
    Ok(output)
}

fn assert_bits_equal(actual: &[SparseEntry], expected: &[SparseEntry]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.term_id, expected.term_id);
        assert_eq!(actual.weight.to_bits(), expected.weight.to_bits());
    }
}

fn compare(logits: &[f32], masks: &[u8], vocabulary: u32) {
    let plan = SpladePostprocessPlan {
        token_count: masks.len() as u32,
        vocabulary_size: vocabulary,
        maximum_non_zero: vocabulary,
    };
    let mut left_budget = budget(vocabulary as usize);
    let mut right_budget = budget(vocabulary as usize);
    let expected = transform_first(logits, masks, plan, &mut left_budget).unwrap();
    let actual = splade_max_log1p_relu(logits, masks, plan, &mut right_budget).unwrap();
    assert_bits_equal(&actual, &expected);
    assert_eq!(
        left_budget.remaining_candidates(),
        right_budget.remaining_candidates()
    );
}

#[test]
fn finite_extremes_subnormals_signed_zero_and_masks_match_transform_first_bits() {
    let row = [
        f32::MAX,
        -f32::MAX,
        f32::MIN_POSITIVE,
        f32::from_bits(1),
        -0.0,
        0.0,
        -1.0,
        1.0,
        f32::from_bits(0x3f800001),
    ];
    let logits = row
        .into_iter()
        .chain(row.into_iter().rev())
        .collect::<Vec<_>>();
    for masks in [[0, 0], [0, 1], [1, 0], [1, 1]] {
        compare(&logits, &masks, 9);
    }
}

#[test]
fn finite_random_bits_match_transform_first_without_tolerance() {
    let mut seed = 0x7283_11ab_u32;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed
    };
    for case in 0..2048 {
        let vocabulary = 1 + case % 63;
        let tokens = 1 + case % 13;
        let logits = (0..vocabulary * tokens)
            .map(|_| {
                let value = f32::from_bits(random());
                if value.is_finite() { value } else { 0.0 }
            })
            .collect::<Vec<_>>();
        let masks = (0..tokens)
            .map(|_| (random() & 1) as u8)
            .collect::<Vec<_>>();
        compare(&logits, &masks, vocabulary);
    }
}

#[test]
fn nonfinite_masked_and_unmasked_rows_never_hide_corruption() {
    let plan = SpladePostprocessPlan {
        token_count: 3,
        vocabulary_size: 5,
        maximum_non_zero: 5,
    };
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        for position in 0..15 {
            for masks in [[1, 1, 1], [0, 0, 0], [1, 0, 1]] {
                let mut logits = vec![1.0; 15];
                logits[position] = bad;
                let mut budget = budget(5);
                assert_eq!(
                    splade_max_log1p_relu(&logits, &masks, plan, &mut budget)
                        .unwrap_err()
                        .code,
                    "SPLADE_POSTPROCESS"
                );
                assert_eq!(budget.remaining_candidates(), 5);
            }
        }
    }
}

#[test]
#[ignore = "explicit optimized paired pooling CPU measurement; not model or storage acceptance"]
fn pooling_cpu_paired_measurement() {
    const VOCABULARY: u32 = 30_522;
    for (tokens, distribution) in [
        (1, "mixed"),
        (16, "mixed"),
        (128, "mixed"),
        (128, "sparse"),
        (128, "negative"),
        (128, "masked"),
    ] {
        let plan = SpladePostprocessPlan {
            token_count: tokens,
            vocabulary_size: VOCABULARY,
            maximum_non_zero: VOCABULARY,
        };
        let logits = (0..plan.logit_count().unwrap())
            .map(|i| match distribution {
                "negative" => -((i % 128) as f32),
                "sparse" if !(i % VOCABULARY as usize).is_multiple_of(512) => -2.0,
                _ => ((i.wrapping_mul(7919) % 1024) as f32 - 768.0) / 32.0,
            })
            .collect::<Vec<_>>();
        let masks = vec![u8::from(distribution != "masked"); tokens as usize];
        let expected =
            transform_first(&logits, &masks, plan, &mut budget(VOCABULARY as usize)).unwrap();
        let actual =
            splade_max_log1p_relu(&logits, &masks, plan, &mut budget(VOCABULARY as usize)).unwrap();
        assert_bits_equal(&actual, &expected);
        let measure = |legacy: bool| {
            let mut budget = budget(VOCABULARY as usize);
            let started = Instant::now();
            let result = if legacy {
                transform_first(black_box(&logits), &masks, plan, &mut budget)
            } else {
                splade_max_log1p_relu(black_box(&logits), &masks, plan, &mut budget)
            }
            .unwrap();
            let elapsed = started.elapsed().as_nanos();
            assert_bits_equal(black_box(&result), &expected);
            elapsed
        };
        let mut ratios = Vec::new();
        for pair in 0..30 {
            let (legacy, current) = if pair % 2 == 0 {
                (measure(true), measure(false))
            } else {
                let current = measure(false);
                (measure(true), current)
            };
            eprintln!(
                "pooling_cpu tokens={tokens} vocab={VOCABULARY} distribution={distribution} pair={pair} legacy_ns={legacy} current_ns={current}"
            );
            ratios.push(current as f64 / legacy.max(1) as f64);
        }
        ratios.sort_by(f64::total_cmp);
        eprintln!(
            "pooling_summary tokens={tokens} distribution={distribution} current_over_legacy_p50={:.4} p95={:.4}; CPU-only",
            ratios[14], ratios[28]
        );
    }
}
