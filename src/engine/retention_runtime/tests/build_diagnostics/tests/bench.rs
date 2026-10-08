use std::{hint::black_box, time::Instant};

use cognivium_testkit::benchmark::{
    distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;

use super::*;

const PAIRS: usize = 30;
const GROUPS: u64 = 20_000;
const MARKS: u64 = 8;

#[test]
#[ignore = "production-profile CPU measurement; requires persistent COGNIVIUM_BUILD_PHASE_REPORT"]
fn actual_build_phase_observer_cpu_ab() {
    if cfg!(debug_assertions) {
        panic!("requires production profile");
    }
    let (file, environment) = report_from_env("COGNIVIUM_BUILD_PHASE_REPORT").unwrap();
    let fixture = Fixture::new();
    let baseline_memory = fixture.memory.usage().used;
    let mut diagnostics = BuildDiagnostics::new(&fixture.memory).unwrap();
    black_box(batch(&mut diagnostics, fixture.accounts(), false));
    black_box(batch(&mut diagnostics, fixture.accounts(), true));
    let mut baseline = Vec::with_capacity(PAIRS);
    let mut observed = Vec::with_capacity(PAIRS);
    for pair in 0..PAIRS {
        for enabled in if pair % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        } {
            let elapsed = batch(&mut diagnostics, fixture.accounts(), enabled);
            if enabled {
                observed.push(elapsed);
            } else {
                baseline.push(elapsed);
            }
        }
    }
    let delta: Vec<_> = baseline
        .iter()
        .zip(&observed)
        .map(|(&before, &after)| after as i128 - before as i128)
        .collect();
    assert_eq!(fixture.io.seal().unwrap(), Default::default());
    assert_eq!(fixture.source.snapshot().unwrap().remaining_candidates, 16);
    assert_eq!(
        fixture.verification.snapshot().unwrap().remaining_io_bytes,
        64
    );
    assert!(!diagnostics.capture_failed);
    let bytes = size_of::<BuildDiagnostics>();
    drop(diagnostics);
    assert_eq!(fixture.memory.usage().used, baseline_memory);
    write_report(file, &json!({
        "schema":1, "kind":"actual-build-phase-diagnostics-cpu-ab", "environment":environment,
        "scope":"Resident CPU observation of actual accounts only; no storage, scheduling, model, native ARM64, HDD or end-to-end performance certification. Stack timeline initialization is identical in both arms; caller reservation and deferred output excluded from both timed arms.",
        "pairs":PAIRS, "groups_per_sample":GROUPS, "marks_per_group":MARKS,
        "observations_per_sample":GROUPS * MARKS, "charged_object_bytes":bytes,
        "baseline_batch":distribution(&baseline), "observed_batch":distribution(&observed),
        "paired_batch_delta_ns":delta,
        "mean_increment_ns_per_mark":delta.iter().sum::<i128>() as f64 / PAIRS as f64 / (GROUPS * MARKS) as f64,
        "relative_ci95":paired_change_ci95(&baseline, &observed),
        "input_digest":cognivium_common::Digest::blake3(b"build-phase;actual-io-source-verification-memory;groups=20000;marks=8;pairs=30;alternating"),
    })).unwrap();
}

fn batch(diagnostics: &mut BuildDiagnostics, accounts: BuildAccounts<'_>, enabled: bool) -> u64 {
    let start = Instant::now();
    let mut checksum = 0u64;
    for group in 0..GROUPS {
        diagnostics.timeline = PhaseTimeline::new();
        for mark in 0..MARKS {
            // Exactly the same trivial caller work in both arms.
            let result = black_box(group).wrapping_add(black_box(mark));
            if enabled {
                diagnostics.record("cpu-only", black_box(accounts), false);
            }
            checksum = checksum.wrapping_add(black_box(result));
        }
        black_box(&diagnostics.timeline);
    }
    black_box(checksum);
    start.elapsed().as_nanos().try_into().unwrap()
}
