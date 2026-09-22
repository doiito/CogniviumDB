use std::hint::black_box;
use std::time::Instant;

use cognivium_page_codec::{CompressionProbeKey, CompressionProbeRegistry};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;

const SAMPLES: usize = 30;
const ITERATIONS: usize = 512;

#[test]
#[ignore = "requires a new COGNIVIUM_COMPRESSION_PROBE_REPORT on persistent storage"]
fn sampled_compression_probe_ab() {
    let (report, environment) = report_from_env("COGNIVIUM_COMPRESSION_PROBE_REPORT").unwrap();
    let registry = CompressionProbeRegistry::with_builtins();
    let probe = registry
        .require(CompressionProbeKey::sampled_correlation())
        .unwrap();
    let mut cases = Vec::new();
    for size in [16 * 1024, 32 * 1024, 64 * 1024] {
        for pattern in ["repeated", "periodic251", "mixed", "random"] {
            let input = input(size, pattern);
            let decisions = [legacy_should_attempt(&input), probe.should_attempt(&input)];
            assert_eq!(decisions[0], pattern == "repeated");
            assert_eq!(decisions[1], pattern != "random");
            let mut elapsed = [Vec::new(), Vec::new()];
            for sample in 0..SAMPLES {
                for policy in [sample % 2, (sample + 1) % 2] {
                    let started = Instant::now();
                    for _ in 0..ITERATIONS {
                        let decision = if policy == 0 {
                            legacy_should_attempt(black_box(&input))
                        } else {
                            probe.should_attempt(black_box(&input))
                        };
                        black_box(decision);
                    }
                    elapsed[policy].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                }
            }
            cases.push(json!({
                "page_bytes":size,
                "pattern":pattern,
                "iterations_per_sample":ITERATIONS,
                "samples_per_policy":SAMPLES,
                "rotating_policy_order":true,
                "legacy":{"decision":decisions[0],"latency":distribution(&elapsed[0])},
                "sampled_correlation_v1":{"decision":decisions[1],"latency":distribution(&elapsed[1])},
                "new_vs_legacy":paired_change_ci95(&elapsed[0], &elapsed[1]),
            }));
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-compression-probe-cpu-ab-v1",
            "environment":environment,
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "scope":"resident input and probe decision only; no codec, allocation, CRC, I/O, fsync or HDD claim",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn legacy_should_attempt(page: &[u8]) -> bool {
    const SAMPLE_BYTES: usize = 256;
    const MAX_HIGH_ENTROPY_SYMBOLS: usize = 144;
    const REPETITION_BLOCK_BYTES: usize = 32;
    const REPETITION_BLOCKS: usize = 16;

    if page.len() < 128 {
        return false;
    }
    let stride = page.len().div_ceil(SAMPLE_BYTES);
    let mut symbols = [false; 256];
    let mut unique = 0usize;
    for byte in page.iter().step_by(stride).take(SAMPLE_BYTES) {
        if !symbols[usize::from(*byte)] {
            symbols[usize::from(*byte)] = true;
            unique += 1;
        }
    }
    if unique <= MAX_HIGH_ENTROPY_SYMBOLS {
        return true;
    }
    page.as_chunks::<REPETITION_BLOCK_BYTES>()
        .0
        .iter()
        .take(REPETITION_BLOCKS)
        .enumerate()
        .any(|(index, block)| {
            page.as_chunks::<REPETITION_BLOCK_BYTES>()
                .0
                .iter()
                .take(REPETITION_BLOCKS)
                .skip(index + 1)
                .any(|candidate| candidate == block)
        })
}

fn input(size: usize, pattern: &str) -> Vec<u8> {
    let mut state = 0xd498_3e71_2a65_c0bfu64;
    (0..size)
        .map(|index| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            match pattern {
                "repeated" => (index % 64) as u8,
                "periodic251" => (index % 251) as u8,
                "mixed" if index % 4 == 0 => state as u8,
                "mixed" => (index % 64) as u8,
                "random" => state as u8,
                _ => unreachable!(),
            }
        })
        .collect()
}
