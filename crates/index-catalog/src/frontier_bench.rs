//! Opt-in resident CPU comparison; not a physical storage or RSS certification.
use std::hint::black_box;
use std::mem::size_of;
use std::time::Instant;

use cognivium_testkit::benchmark::{
    ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::json;

use super::frontier_tests::ready;
use super::*;

fn fixture(history: u64) -> IndexCatalog {
    let catalog = IndexCatalog::default();
    let id = IndexId::parse("live-0").unwrap();
    catalog
        .publish_ready(ready(id.as_str(), 1, 0, ConsistencyCapability::Synchronous))
        .unwrap();
    catalog
        .activate(&id, Generation(1), None, CommitSeq(0))
        .unwrap();
    let mut previous = Generation(1);
    for ordinal in 1..=history {
        let sequence = ordinal * 3;
        if ordinal % 2 == 1 {
            catalog
                .publish_ready(ready(
                    "failed-history",
                    ordinal,
                    sequence,
                    ConsistencyCapability::DeltaAware,
                ))
                .unwrap();
            catalog
                .mark_failed(
                    &IndexId::parse("failed-history").unwrap(),
                    Generation(ordinal),
                    "BENCHMARK",
                )
                .unwrap();
        } else {
            let next = Generation(ordinal + 1);
            catalog
                .publish_ready(ready(
                    id.as_str(),
                    next.0,
                    sequence,
                    ConsistencyCapability::Synchronous,
                ))
                .unwrap();
            catalog
                .activate(&id, next, Some(previous), CommitSeq(sequence))
                .unwrap();
            catalog
                .reclaim(&id, &[previous], CommitSeq(sequence + 1))
                .unwrap();
            previous = next;
        }
    }
    for index in 1..8 {
        let consistency = if index % 2 == 0 {
            ConsistencyCapability::Synchronous
        } else {
            ConsistencyCapability::DeltaAware
        };
        catalog
            .publish_ready(ready(&format!("live-{index}"), 1, 0, consistency))
            .unwrap();
    }
    catalog
        .publish_ready(ready(
            "eventual",
            1,
            0,
            ConsistencyCapability::EventuallyConsistent,
        ))
        .unwrap();
    catalog.verify(None).unwrap();
    assert_eq!(catalog.read().unwrap().entries.len(), history as usize + 9);
    assert_eq!(catalog.read().unwrap().live.snapshot().len(), 9);
    catalog
}

/// Exact previous successful advancement path: two lock scopes and two history scans per bucket.
fn legacy_advance(catalog: &IndexCatalog, sequence: CommitSeq) -> Result<()> {
    for consistency in [
        ConsistencyCapability::Synchronous,
        ConsistencyCapability::DeltaAware,
    ] {
        let mut state = catalog.write()?;
        let selected = |record: &&mut GenerationRecord| {
            matches!(
                record.state,
                LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
            ) && record.descriptor.capabilities.consistency == consistency
        };
        for record in state.entries.values_mut().filter(selected) {
            if sequence < record.watermark.delta_seq {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "catalog watermark moved backwards",
                ));
            }
        }
        for record in state.entries.values_mut().filter(selected) {
            record.watermark.delta_seq = sequence;
        }
    }
    Ok(())
}

fn sample(
    catalog: &IndexCatalog,
    legacy: bool,
    next: &mut u64,
    repeats: u64,
) -> (u64, ThreadSchedstat) {
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    for _ in 0..repeats {
        *next = next.checked_add(1).unwrap();
        if legacy {
            legacy_advance(black_box(catalog), black_box(CommitSeq(*next))).unwrap();
        } else {
            catalog
                .advance_replayable(black_box(CommitSeq(*next)))
                .unwrap();
        }
    }
    let wall = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    (wall, cpu)
}

fn assert_equivalent(old: &IndexCatalog, new: &IndexCatalog, history: u64, sequence: u64) {
    old.verify(None).unwrap();
    new.verify(None).unwrap();
    let old = old.read().unwrap();
    let new = new.read().unwrap();
    assert_eq!(old.active, new.active);
    assert_eq!(old.live.snapshot(), new.live.snapshot());
    assert_eq!(old.entries.len(), history as usize + 9);
    for ((key, old), (new_key, new)) in old.entries.iter().zip(&new.entries) {
        assert_eq!(key, new_key);
        assert_eq!(
            serde_json::to_vec(old).unwrap(),
            serde_json::to_vec(new).unwrap()
        );
        if matches!(
            new.state,
            LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
        ) {
            let expected = if new.descriptor.capabilities.consistency
                == ConsistencyCapability::EventuallyConsistent
            {
                0
            } else {
                sequence
            };
            assert_eq!(new.watermark.delta_seq.0, expected);
        }
    }
}

fn p95(values: &[u64]) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * 95).div_ceil(100) - 1]
}

#[test]
#[ignore = "requires clean production build and new persistent COGNIVIUM_CATALOG_FRONTIER_REPORT"]
fn catalog_frontier_history_cpu_ab() {
    if cfg!(debug_assertions) {
        panic!("use --profile production");
    }
    let commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let status = command("git", &["status", "--porcelain"]).unwrap();
    assert!(
        status.lines().all(|line| line.ends_with(" .gitignore")),
        "source must be committed: {status}"
    );
    let (report, environment) = report_from_env("COGNIVIUM_CATALOG_FRONTIER_REPORT").unwrap();
    let mut cases = Vec::new();
    let mut all_passed = true;
    for history in [0, 4_096, 65_536] {
        let old = fixture(history);
        let new = fixture(history);
        let mut next = [history * 3 + 10; 2];
        let mut repeats = 1;
        let mut calibration = Vec::new();
        loop {
            let old_sample = sample(&old, true, &mut next[0], repeats);
            let new_sample = sample(&new, false, &mut next[1], repeats);
            calibration.push(json!({"repeats":repeats,"old_wall_ns":old_sample.0,"new_wall_ns":new_sample.0,"old_cpu":old_sample.1,"new_cpu":new_sample.1}));
            if [old_sample, new_sample]
                .iter()
                .all(|(wall, cpu)| *wall >= 10_000_000 && cpu.execution_ns >= 10_000_000)
            {
                break;
            }
            repeats = repeats.checked_mul(2).unwrap();
            assert!(
                repeats <= 1_048_576,
                "CPU resolution could not be calibrated"
            );
        }
        assert_equivalent(&old, &new, history, next[0]);
        eprintln!(
            "catalog history={history}: calibrated {repeats} commits per arm, collecting 30 pairs"
        );
        let mut wall: [Vec<u64>; 2] = Default::default();
        let mut cpu: [Vec<ThreadSchedstat>; 2] = Default::default();
        for round in 0..30 {
            for position in 0..2 {
                let arm = (round + position) % 2;
                let catalog = if arm == 0 { &old } else { &new };
                let value = sample(catalog, arm == 0, &mut next[arm], repeats);
                wall[arm].push(value.0);
                cpu[arm].push(value.1);
            }
            assert_eq!(next[0], next[1]);
            assert_equivalent(&old, &new, history, next[0]);
            if round % 5 == 4 {
                eprintln!("catalog history={history}: completed {} pairs", round + 1);
            }
        }
        let execution: [Vec<u64>; 2] =
            std::array::from_fn(|arm| cpu[arm].iter().map(|value| value.execution_ns).collect());
        let measurable = execution.iter().flatten().all(|value| *value > 0);
        let cpu_interval = measurable.then(|| paired_change_ci95(&execution[0], &execution[1]));
        let wall_ratio = p95(&wall[1]) as f64 / p95(&wall[0]) as f64;
        let cpu_ratio =
            (p95(&execution[0]) > 0).then(|| p95(&execution[1]) as f64 / p95(&execution[0]) as f64);
        let wall_increment = p95(&wall[1]).saturating_sub(p95(&wall[0])) as f64 / repeats as f64;
        let cpu_increment =
            p95(&execution[1]).saturating_sub(p95(&execution[0])) as f64 / repeats as f64;
        let passed = measurable
            && if history == 0 {
                wall_increment <= 1_000.0 && cpu_increment <= 1_000.0
            } else {
                wall_ratio <= 0.5
                    && cpu_ratio.is_some_and(|ratio| ratio <= 0.5)
                    && cpu_interval
                        .as_ref()
                        .and_then(|value| value["upper"].as_f64())
                        .is_some_and(|upper| upper <= -0.5)
            };
        all_passed &= passed;
        let key_lower_bound: usize = new
            .read()
            .unwrap()
            .live
            .snapshot()
            .iter()
            .map(|(_, (id, _))| size_of::<frontier::GenerationKey>() + id.as_str().len())
            .sum();
        cases.push(json!({
            "terminal_history":history,"live_members":9,"selected_members":8,"repeats_per_sample":repeats,
            "calibration":calibration,"samples_per_arm":30,"equivalence_checks":31,
            "old_wall":distribution(&wall[0]),"new_wall":distribution(&wall[1]),
            "wall_relative_ci95":paired_change_ci95(&wall[0], &wall[1]),
            "old_schedstat":thread_schedstat_report(&cpu[0]),"new_schedstat":thread_schedstat_report(&cpu[1]),
            "cpu_relative_ci95":cpu_interval,"frontier_key_size_lower_bound_bytes":key_lower_bound,
            "gate":{"passed":passed,"measurable_cpu":measurable,"wall_p95_ratio":wall_ratio,"cpu_p95_ratio":cpu_ratio,
                "wall_increment_ns_per_commit":wall_increment,"cpu_increment_ns_per_commit":cpu_increment,
                "small_max_increment_ns":1_000,"large_max_p95_ratio":0.5,"large_max_cpu_ci_upper":-0.5}
        }));
    }
    write_report(report, &json!({
        "schema":1,"kind":"catalog-live-generation-cpu-ablation","source_commit":commit,"source_status":status,
        "environment":environment,"passed":all_passed,"cases":cases,
        "scope":"CPU-resident catalog; all fixture setup and full equivalence audits outside timed paths. Key-memory lower bound includes key object size and UTF-8 length, excludes spare string capacity, BTree nodes, allocator and full process RSS. No physical-HDD, cold-cache, foreground-query interference or dual-native certification."
    })).unwrap();
    assert!(
        all_passed,
        "catalog frontier CPU gate failed; retain and inspect report"
    );
}
