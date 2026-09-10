use super::frame;
use cognivium_testkit::benchmark::{self, distribution, paired_change_ci95};
use serde_json::json;
use std::{hint::black_box, time::Instant};

fn legacy_header(payload: &[u8]) -> [u8; 20] {
    let mut bytes = [0; 20];
    bytes[..8].copy_from_slice(b"CGWL\x01\0\0\0");
    bytes[8..16].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes[16..20].copy_from_slice(&cognivium_common::checksum::hash(payload).to_le_bytes());
    bytes
}

#[test]
#[ignore = "requires COGNIVIUM_WAL_HEADER_REPORT on persistent media; CPU-only overhead ablation"]
fn wal_header_cpu_cost() {
    let (file, environment) = benchmark::report_from_env("COGNIVIUM_WAL_HEADER_REPORT").unwrap();
    let mut cases = Vec::new();
    const ITERATIONS: u64 = 4096;
    for length in [0, 128, 4096, 65536] {
        let payload: Vec<_> = (0..length).map(|i| (i * 37) as u8).collect();
        // Exclude one-time process kernel selection/self-check from the steady-state ablation.
        black_box(frame::header(1, black_box(&payload)).unwrap());
        black_box(legacy_header(black_box(&payload)));
        let mut old = Vec::new();
        let mut new = Vec::new();
        for sample in 0..30 {
            for checksummed in [sample % 2 == 0, sample % 2 != 0] {
                let start = Instant::now();
                if checksummed {
                    for sequence in 1..=ITERATIONS {
                        black_box(frame::header(black_box(sequence), black_box(&payload)).unwrap());
                    }
                    new.push(start.elapsed().as_nanos().try_into().unwrap());
                } else {
                    for _ in 1..=ITERATIONS {
                        black_box(legacy_header(black_box(&payload)));
                    }
                    old.push(start.elapsed().as_nanos().try_into().unwrap());
                }
            }
        }
        cases.push(
            json!({"payload_bytes":length, "headers_per_sample":ITERATIONS,
            "legacy_v1_cpu":distribution(&old), "production_v2_cpu":distribution(&new),
            "paired_relative_change_ci95":paired_change_ci95(&old, &new),
            "extra_bytes_per_frame":12}),
        );
    }
    benchmark::write_report(file, &json!({"schema":"cognivium.wal-header-cpu-cost.v1",
        "source_commit":benchmark::command("git", &["rev-parse", "HEAD"]).unwrap(),
        "source_dirty":!benchmark::command("git", &["status", "--porcelain"]).unwrap().is_empty(),
        "environment":environment, "samples":30, "cases":cases,
        "checksum":cognivium_common::checksum::process_kernel().info(),
        "scope":"actual production header function under production-profile unit harness versus legacy header assembly using the same CRC policy; different safety semantics and bytes; CPU-only repeated hot payload; no storage speedup inference"
    })).unwrap();
}
