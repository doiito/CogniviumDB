//! Opt-in CPU ablation for dynamic proof-memory governance.
use std::hint::black_box;
use std::mem::size_of;
use std::time::Instant;

use cognivium_testkit::benchmark::{
    ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::json;

use super::*;

#[derive(Debug, Clone, Copy)]
enum Mode {
    Standalone,
    Governed,
}

fn digest(ordinal: u64) -> [u8; 32] {
    let mut value = [0_u8; 32];
    value[..8].copy_from_slice(&ordinal.to_le_bytes());
    value[8..16].copy_from_slice(&ordinal.rotate_left(17).to_le_bytes());
    value
}

fn logical_budget(entries: usize) -> usize {
    let pages = entries.div_ceil(PAGE_ENTRIES).max(1);
    entries
        .checked_mul(size_of::<Entry>())
        .and_then(|bytes| {
            (pages + 1)
                .checked_mul(size_of::<Vec<Entry>>())
                .and_then(|directory| bytes.checked_add(directory))
        })
        .and_then(|bytes| bytes.checked_add(size_of::<Entry>()))
        .unwrap()
}

fn exercise(entries: usize, repeats: usize, mode: Mode, governed: &SharedMemoryBudget) -> usize {
    let budget = logical_budget(entries);
    let mut total = 0_usize;
    for repeat in 0..repeats {
        let first = 7_u64;
        let mut table = match mode {
            Mode::Standalone => OrdinalProofTable::with_first(first, budget),
            Mode::Governed => OrdinalProofTable::with_first_and_memory(first, budget, governed),
        }
        .unwrap();
        for offset in 0..entries {
            let ordinal = first + offset as u64;
            table
                .append(ordinal, black_box(digest(ordinal ^ repeat as u64)))
                .unwrap();
        }
        let last = first + entries as u64 - 1;
        table.matches(last, &digest(last ^ repeat as u64)).unwrap();
        assert_eq!(table.len(), entries as u64);
        total = total
            .wrapping_add(table.allocated_bytes())
            .wrapping_add(table.charged_bytes());
        drop(table);
        assert_eq!(governed.usage().used, 0);
    }
    black_box(total)
}

fn sample(
    entries: usize,
    repeats: usize,
    mode: Mode,
    governed: &SharedMemoryBudget,
) -> (u64, ThreadSchedstat) {
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let _ = exercise(entries, repeats, mode, governed);
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    (wall_ns, cpu)
}

fn percentile95(values: &[u64]) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * 95).div_ceil(100) - 1]
}

#[test]
#[ignore = "requires a new COGNIVIUM_PROOF_MEMORY_REPORT on persistent storage"]
fn recovery_proof_memory_governance_ab() {
    let source_commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let relevant_changes = source_status
        .lines()
        .filter(|line| !line.ends_with(" .gitignore"))
        .collect::<Vec<_>>();
    assert!(
        relevant_changes.is_empty(),
        "benchmark source files must be clean: {relevant_changes:?}"
    );
    let (report, environment) = report_from_env("COGNIVIUM_PROOF_MEMORY_REPORT").unwrap();
    let mut cases = Vec::new();
    let mut all_passed = true;
    for (entries, repeats) in [(1, 262_144), (4096, 64), (65_536, 4), (262_144, 1)] {
        let budget = logical_budget(entries);
        let limit = OrdinalProofTable::maximum_governed_charge(budget, 1).unwrap();
        let governed = SharedMemoryBudget::new(limit);
        for _ in 0..4 {
            let _ = exercise(entries, repeats, Mode::Standalone, &governed);
            let _ = exercise(entries, repeats, Mode::Governed, &governed);
        }
        let mut wall: [Vec<u64>; 2] = Default::default();
        let mut cpu: [Vec<ThreadSchedstat>; 2] = Default::default();
        for round in 0..30 {
            for position in 0..2 {
                let index = (round + position) % 2;
                let mode = if index == 0 {
                    Mode::Standalone
                } else {
                    Mode::Governed
                };
                let (wall_ns, schedstat) = sample(entries, repeats, mode, &governed);
                wall[index].push(wall_ns);
                cpu[index].push(schedstat);
            }
        }
        let standalone_cpu = cpu[0]
            .iter()
            .map(|value| value.execution_ns)
            .collect::<Vec<_>>();
        let governed_cpu = cpu[1]
            .iter()
            .map(|value| value.execution_ns)
            .collect::<Vec<_>>();
        let standalone_wall_p95 = percentile95(&wall[0]);
        let governed_wall_p95 = percentile95(&wall[1]);
        let wall_ratio = governed_wall_p95 as f64 / standalone_wall_p95 as f64;
        let standalone_cpu_p95 = percentile95(&standalone_cpu);
        let governed_cpu_p95 = percentile95(&governed_cpu);
        let cpu_ratio =
            (standalone_cpu_p95 != 0).then(|| governed_cpu_p95 as f64 / standalone_cpu_p95 as f64);
        let cpu_ci95 = standalone_cpu
            .iter()
            .all(|value| *value != 0)
            .then(|| paired_change_ci95(&standalone_cpu, &governed_cpu));
        let wall_increment_ns_per_proof =
            governed_wall_p95.saturating_sub(standalone_wall_p95) as f64 / repeats as f64;
        let cpu_increment_ns_per_proof =
            governed_cpu_p95.saturating_sub(standalone_cpu_p95) as f64 / repeats as f64;
        let (passed, gate) = if entries == 1 {
            let maximum_increment_ns_per_proof = 100.0;
            let passed = wall_increment_ns_per_proof <= maximum_increment_ns_per_proof
                && cpu_increment_ns_per_proof <= maximum_increment_ns_per_proof;
            (
                passed,
                json!({
                    "kind":"absolute-per-proof",
                    "maximum_increment_ns_per_proof":maximum_increment_ns_per_proof,
                    "wall_increment_ns_per_proof":wall_increment_ns_per_proof,
                    "cpu_increment_ns_per_proof":cpu_increment_ns_per_proof,
                    "wall_ratio":wall_ratio,
                    "cpu_ratio":cpu_ratio,
                    "passed":passed,
                }),
            )
        } else {
            let maximum_ratio = 1.05;
            let passed = wall_ratio <= maximum_ratio
                && cpu_ratio.is_some_and(|ratio| ratio <= maximum_ratio);
            (
                passed,
                json!({
                    "kind":"relative-p95",
                    "maximum_ratio":maximum_ratio,
                    "wall_ratio":wall_ratio,
                    "cpu_ratio":cpu_ratio,
                    "passed":passed,
                }),
            )
        };
        all_passed &= passed;
        cases.push(json!({
            "entries":entries,
            "repeats_per_sample":repeats,
            "logical_budget_bytes":budget,
            "governed_limit_bytes":limit,
            "samples_per_path":30,
            "standalone_wall":distribution(&wall[0]),
            "governed_wall":distribution(&wall[1]),
            "governed_wall_relative_ci95":paired_change_ci95(&wall[0], &wall[1]),
            "standalone_schedstat":thread_schedstat_report(&cpu[0]),
            "governed_schedstat":thread_schedstat_report(&cpu[1]),
            "governed_cpu_relative_ci95":cpu_ci95,
            "p95_gate":gate,
            "parent_used_after_each_repeat":0,
        }));
    }
    write_report(report, &json!({
        "schema":1,
        "kind":"ordinal-proof-parent-governance-cpu-ablation",
        "source_commit":source_commit,
        "source_clean_except_user_gitignore":true,
        "source_status":source_status,
        "environment":environment,
        "scope":"CPU-resident deterministic digest insertion. The governed child is reused outside timed sections; each timed repeat allocates and drops one proof table. No WAL, filesystem data path, device throughput, RSS, cold-cache or physical-HDD certification.",
        "cases":cases,
    }))
    .unwrap();
    assert!(
        all_passed,
        "one or more proof-memory performance gates failed; inspect the report"
    );
}
