//! Hard-limit plans must release the blocked slot and retain all original caps.
use super::*;

fn disjoint(levels: &[u8]) -> Vec<Arc<ImmutableRun>> {
    levels
        .iter()
        .enumerate()
        .map(|(i, level)| {
            let id = format!("hard-limit-{i:04}");
            run(&id, &id, i as u64 + 1, *level)
        })
        .collect()
}

fn l0_after(runs: &[Arc<ImmutableRun>], plan: MergePlan) -> usize {
    let selected = &runs[plan.start..plan.end];
    let output_level = match plan.kind {
        MergeKind::Promote(level) => level,
        MergeKind::Coalesce => selected.iter().map(|run| run.level()).max().unwrap(),
    };
    runs.iter().filter(|run| run.level() == 0).count()
        - selected.iter().filter(|run| run.level() == 0).count()
        + usize::from(output_level == 0)
}

#[test]
fn hard_active_limit_preserves_promotion_priority_and_falls_back_for_mixed_levels() {
    let config = LocalStorageConfig {
        max_active_runs: 4,
        l0_hard_runs: 4,
        ..Default::default()
    };
    let ordinary = disjoint(&[0, 0, 0, 0]);
    let plan = select(&ordinary, summarize(&ordinary).unwrap(), &config)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!(plan.kind, MergeKind::Promote(1));
    let mixed = disjoint(&[1, 0, 0, 0]);
    let summary = summarize(&mixed).unwrap();
    assert_eq!(summary.peak, 1);
    let plan = select(&mixed, summary, &config).unwrap().plan.unwrap();
    assert_eq!(plan.kind, MergeKind::Coalesce);
    assert!(mixed.len() - (plan.end - plan.start) + 1 < config.max_active_runs);
    assert!(merged_peak(&mixed, plan.start, plan.end).unwrap() <= summary.peak);
}

#[test]
fn hard_l0_limit_skips_nonfreeing_promotions_and_supports_interleaved_levels() {
    let config = LocalStorageConfig::default();
    let mut levels = vec![1; 4];
    levels.extend([0; 16]);
    let runs = disjoint(&levels);
    let plan = select(&runs, summarize(&runs).unwrap(), &config)
        .unwrap()
        .plan
        .unwrap();
    assert!(l0_after(&runs, plan) < config.l0_hard_runs);
    assert_eq!(plan.kind, MergeKind::Promote(1));
    let interleaved = (0..16).flat_map(|i| [1 + i % 8, 0]).collect::<Vec<_>>();
    let runs = disjoint(&interleaved);
    let plan = select(&runs, summarize(&runs).unwrap(), &config)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!(plan.kind, MergeKind::Coalesce);
    assert!(l0_after(&runs, plan) < config.l0_hard_runs);
}

#[test]
fn hard_limit_fallback_does_not_renew_candidate_byte_or_row_limits() {
    let runs = disjoint(&[1, 0, 0, 0]);
    let summary = summarize(&runs).unwrap();
    let mut config = LocalStorageConfig {
        max_active_runs: 4,
        l0_hard_runs: 4,
        max_compaction_plan_candidates: 1,
        ..Default::default()
    };
    let exhausted = select(&runs, summary, &config).unwrap();
    assert!(exhausted.exhausted && exhausted.plan.is_none());
    assert_eq!(exhausted.candidates, 1);
    config.max_compaction_plan_candidates = 2;
    let bounded = select(&runs, summary, &config).unwrap();
    assert!(bounded.plan.is_some() && !bounded.exhausted);
    assert_eq!(bounded.candidates, 2);
    config.max_compaction_plan_candidates = 256;
    config.max_compaction_bytes = 1;
    assert!(select(&runs, summary, &config).unwrap().plan.is_none());
    config.max_compaction_bytes = usize::MAX;
    config.columnar.max_rows = 1;
    assert!(select(&runs, summary, &config).unwrap().plan.is_none());
}

#[test]
fn simultaneous_source_and_l0_pressure_requires_real_l0_progress() {
    let config = LocalStorageConfig {
        l0_hard_runs: 4,
        range_source_soft_limit: 2,
        range_source_hard_limit: 32,
        ..Default::default()
    };
    let runs = [1, 1, 1, 1, 0, 0, 0, 0]
        .into_iter()
        .enumerate()
        .map(|(i, level)| run("a", "z", i as u64 + 1, level))
        .collect::<Vec<_>>();
    let summary = summarize(&runs).unwrap();
    enforce(summary, &config).unwrap();
    let plan = select(&runs, summary, &config).unwrap().plan.unwrap();
    assert!(l0_after(&runs, plan) < config.l0_hard_runs);
    assert!(merged_peak(&runs, plan.start, plan.end).unwrap() <= summary.peak);
}

#[test]
fn hard_limit_fallback_preserves_configured_top_barrier_and_original_source_override() {
    let config = LocalStorageConfig {
        max_active_runs: 2,
        l0_hard_runs: 2,
        compaction_fan_in: 2,
        max_run_level: 1,
        ..Default::default()
    };
    for levels in [[1, 1], [1, 0]] {
        let runs = disjoint(&levels);
        let ordinary = select(&runs, summarize(&runs).unwrap(), &config).unwrap();
        assert!(ordinary.plan.is_none() && !ordinary.exhausted);
    }
    let source_config = LocalStorageConfig {
        range_source_soft_limit: 1,
        ..config.clone()
    };
    let runs = vec![run("a", "z", 1, 1), run("a", "z", 2, 1)];
    let pressure = select(&runs, summarize(&runs).unwrap(), &source_config).unwrap();
    assert_eq!(pressure.plan.unwrap().kind, MergeKind::Coalesce);
    let runs = disjoint(&[0, 0, 0, 0]);
    let lower_config = LocalStorageConfig {
        max_active_runs: 4,
        l0_hard_runs: 4,
        compaction_fan_in: 4,
        max_compaction_bytes: runs[..2].iter().map(|run| run.encoded_len()).sum(),
        ..config
    };
    let lower = select(&runs, summarize(&runs).unwrap(), &lower_config)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!(lower.kind, MergeKind::Coalesce);
    assert_eq!(lower.end - lower.start, 2);
}
