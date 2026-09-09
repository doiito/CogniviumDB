use std::hint::black_box;
use std::time::Instant;

use cognivium_testkit::benchmark::{
    distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;

use super::*;

#[test]
#[ignore = "requires new COGNIVIUM_CRC_BENCH_REPORT on persistent storage"]
fn crc_kernel_ab() {
    let (report, environment) = report_from_env("COGNIVIUM_CRC_BENCH_REPORT").unwrap();
    let portable = Crc32Kernel::new(Crc32Mode::Portable).unwrap();
    let mut cases = Vec::new();
    for size in [0, 64, 128, 4096, 32768, 65536, 1024 * 1024] {
        let mut seed = 0x84ba_f731_964a_712eu64;
        let input: Vec<_> = (0..size + 33)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        for offset in [0, 1, 31] {
            let bytes = &input[offset..offset + size];
            let expected = tests::oracle(bytes);
            let iterations = (4 * 1024 * 1024 / size.max(1)).clamp(32, 8192);
            let mut samples: [Vec<u64>; 3] = Default::default();
            // Warm up every path before collecting alternating batches.
            for _ in 0..8 {
                assert_eq!(hash(black_box(bytes)), expected);
                assert_eq!(portable.hash(black_box(bytes)), expected);
                assert_eq!(crc32fast::hash(black_box(bytes)), expected);
            }
            for sample in 0..30 {
                for position in 0..3 {
                    let mode = (sample + position) % 3;
                    let start = Instant::now();
                    let mut observed = 0u32;
                    for _ in 0..iterations {
                        observed = black_box(match mode {
                            0 => crc32fast::hash(black_box(bytes)),
                            1 => hash(black_box(bytes)),
                            _ => portable.hash(black_box(bytes)),
                        });
                    }
                    samples[mode].push(start.elapsed().as_nanos() as u64);
                    assert_eq!(observed, expected);
                }
            }
            cases.push(json!({"bytes":size,"offset":offset,"iterations_per_sample":iterations,
                "digest":crate::Digest::blake3(bytes),"crc32":expected,
                "direct_dependency":distribution(&samples[0]),"common_auto":distribution(&samples[1]),"portable":distribution(&samples[2]),
                "auto_relative_to_direct_ci95":paired_change_ci95(&samples[0],&samples[1]),
                "auto_relative_to_portable_ci95":paired_change_ci95(&samples[2],&samples[1])}));
        }
    }
    write_report(report, &json!({"schema":1,"kind":"crc-kernel-cpu-ab","environment":environment,
        "kernel":process_kernel().info(),"scope":"CPU resident input; old direct dependency vs common auto vs portable. Timed loops use black_box; totals are ns per batch, not per call. No WAL, fsync, disk throughput, RSS or independent-host certification.","cases":cases})).unwrap();
}
