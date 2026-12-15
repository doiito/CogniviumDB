use super::*;
use cognivium_storage_columnar::{PhysicalRow, RowOperation};
use cognivium_types::{CommitSeq, ResourceId};
mod hard_limits;

fn run(min: &str, max: &str, seq: u64, level: u8) -> Arc<ImmutableRun> {
    let ids = if min == max {
        vec![min]
    } else {
        vec![min, max]
    };
    let rows = ids
        .into_iter()
        .map(|id| PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: "type".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![1],
        })
        .collect();
    Arc::new(
        ImmutableRun::build(
            rows,
            CommitSeq(seq),
            CommitSeq(seq),
            level,
            Default::default(),
        )
        .unwrap()
        .1,
    )
}

#[test]
fn key_ranges_not_global_file_counts_or_l0_define_the_peak() {
    let config = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        ..Default::default()
    };
    let disjoint = (0..12)
        .map(|n| {
            let id = format!("key-{n:03}");
            run(&id, &id, n + 1, 0)
        })
        .collect::<Vec<_>>();
    let summary = summarize(&disjoint).unwrap();
    assert_eq!(
        summary,
        SourceSummary {
            peak: 1,
            nonempty_runs: 12
        }
    );
    enforce(summary, &config).unwrap();
    let overlapping = [0, 1, 4, 8]
        .into_iter()
        .enumerate()
        .map(|(i, level)| run("a", "z", i as u64 + 1, level))
        .collect::<Vec<_>>();
    assert_eq!(summarize(&overlapping).unwrap().peak, 4);
    assert!(enforce(summarize(&overlapping).unwrap(), &config).is_err());
    let bounds = LocalStorageConfig {
        range_source_soft_limit: 2,
        range_source_hard_limit: 4,
        compaction_fan_in: 2,
        ..Default::default()
    };
    let choice = select(&overlapping, summarize(&overlapping).unwrap(), &bounds)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!(
        choice,
        MergePlan {
            start: 0,
            end: 2,
            kind: MergeKind::Coalesce
        }
    );
}

#[test]
fn hull_growth_and_planning_bytes_rows_and_candidate_limits_are_checked() {
    let runs = vec![
        run("a", "c", 1, 0),
        run("x", "z", 2, 0),
        run("m", "n", 3, 1),
        run("m", "n", 4, 2),
    ];
    assert_eq!(summarize(&runs).unwrap().peak, 2);
    assert_eq!(merged_peak(&runs, 0, 2).unwrap(), 3); // Fewer files, worse gap fan-out.
    let mut config = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        compaction_fan_in: 2,
        ..Default::default()
    };
    let choice = select(&runs, summarize(&runs).unwrap(), &config)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!((choice.start, choice.end), (2, 4));
    config.max_compaction_plan_candidates = 1;
    let rejected = select(&runs, summarize(&runs).unwrap(), &config).unwrap();
    assert!(rejected.exhausted && rejected.plan.is_none());
    assert_eq!(rejected.candidates, 1);
    config.max_compaction_plan_candidates = 256;
    config.max_compaction_bytes = 1;
    assert!(
        select(&runs, summarize(&runs).unwrap(), &config)
            .unwrap()
            .plan
            .is_none()
    );
    config.max_compaction_bytes = usize::MAX;
    config.columnar.max_rows = 1;
    assert!(
        select(&runs, summarize(&runs).unwrap(), &config)
            .unwrap()
            .plan
            .is_none()
    );
    assert_eq!(projected_freeze_peak(&runs, Some(("n", "n"))).unwrap(), 3);
    assert_eq!(projected_freeze_peak(&runs, Some(("za", "zz"))).unwrap(), 2);
}

#[test]
fn bridge_coalescing_reduces_files_without_increasing_peak() {
    let runs = vec![
        run("a", "a", 1, 0),
        run("z", "z", 2, 4),
        run("a", "a", 3, 8),
        run("z", "z", 4, 1),
    ];
    let config = LocalStorageConfig {
        range_source_soft_limit: 1,
        range_source_hard_limit: 2,
        compaction_fan_in: 2,
        ..Default::default()
    };
    let choice = select(&runs, summarize(&runs).unwrap(), &config)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!(choice.kind, MergeKind::Coalesce);
    assert_eq!(merged_peak(&runs, choice.start, choice.end).unwrap(), 2);
    assert!(choice.end - choice.start >= 2);
}

#[test]
fn equal_debt_prefers_small_input_instead_of_rewriting_the_oldest_prefix() {
    let large_rows = (0..30)
        .map(|n| PhysicalRow {
            resource_id: ResourceId::parse("shared").unwrap(),
            commit_seq: CommitSeq(n + 1),
            type_url: "type".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![1; 4096],
        })
        .collect();
    let large = Arc::new(
        ImmutableRun::build(
            large_rows,
            CommitSeq(1),
            CommitSeq(30),
            0,
            Default::default(),
        )
        .unwrap()
        .1,
    );
    let runs = vec![
        large,
        run("shared", "shared", 31, 0),
        run("shared", "shared", 32, 0),
    ];
    let config = LocalStorageConfig {
        range_source_soft_limit: 2,
        range_source_hard_limit: 4,
        ..Default::default()
    };
    let selected = select(&runs, summarize(&runs).unwrap(), &config)
        .unwrap()
        .plan
        .unwrap();
    assert_eq!((selected.start, selected.end), (1, 3));
}
