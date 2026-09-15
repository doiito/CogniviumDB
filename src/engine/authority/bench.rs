//! Opt-in Engine typed authority scan persistent-media certification.
//!
//! This test is ignored by normal CI. It refuses volatile paths and never
//! upgrades a persistent or virtual-disk result into physical-HDD evidence.
mod config;
mod report;
mod sample;
mod workload;

use config::{BenchConfig, CodecArm};
use report::{case_report, certification_verdict, codec_comparisons};
use sample::run_case;
use workload::{Fixture, WorkloadCase};

use cognivium_testkit::benchmark::{command, report_from_env, write_report};
use serde_json::json;

#[test]
#[ignore = "requires persistent COGNIVIUM_AUTHORITY_BENCH_ROOT and a new COGNIVIUM_AUTHORITY_BENCH_REPORT"]
fn persistent_engine_typed_authority_scan() {
    let config = BenchConfig::from_env();
    config.validate_report_mount().unwrap();
    let (report_file, mut environment) =
        report_from_env("COGNIVIUM_AUTHORITY_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(config.cache_protocol);
    environment["host_exclusive"] = json!(config.host_exclusive);
    environment["data_mount"] = json!(config.mount);
    environment["block_devices"] = json!(config.devices.devices);
    environment["hdd_declaration"] = json!(config.hdd_declaration);

    let mut codec_results = Vec::new();
    for codec in CodecArm::ALL {
        let mut fixture = Fixture::build(&config, codec);
        let mut cases = Vec::new();
        for case in WorkloadCase::BASE {
            cases.push(run_case(&config, &fixture, case));
        }
        fixture.apply_mixed_history();
        for case in WorkloadCase::MIXED {
            cases.push(run_case(&config, &fixture, case));
        }
        codec_results.push((codec, fixture.report(), cases));
    }

    let (certified, reasons) = certification_verdict(&config, &codec_results);
    let result = json!({
        "schema":"cognivium-engine-typed-authority-hdd-ab-v2",
        "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
        "implementation_status":config.implementation_status,
        "environment":environment,
        "crc32_kernel":config.crc_kernel,
        "configuration":config.report(),
        "samples_per_arm":config.samples,
        "alternating_paired_order":true,
        "timed_scope":"one fixed-snapshot Engine query; typed arm includes every bounded candidate page, authority point-batch, closure, global result selection and projection; baseline arm uses the existing in-memory authority executor",
        "excluded_scope":"fixture generation, checkpoint, reopen, environment observation, report serialization, cache eviction and maintenance interference",
        "counter_scope":"typed logical receipt, storage backend receipt, Linux process I/O and leaf block-device stats are independent evidence layers; predicate work may include decoded K+1 boundary groups while accepted physical candidates exclude stopped lookahead",
        "certification":{
            "requested":config.certify,
            "candidate_codec":config.candidate_codec.map(CodecArm::name),
            "status":if config.certify && certified {"engine_candidate_passed"} else if config.certify {"rejected"} else {"persistent_regression_only"},
            "reasons":reasons,
            "production_hdd_certified":false,
            "native_x86_64_complete":false,
            "native_aarch64_complete":false,
        },
        "codec_comparisons":codec_comparisons(&codec_results),
        "codecs":codec_results.iter().map(|(codec, fixture, cases)| json!({
            "codec":codec.name(),
            "fixture":fixture,
            "cases":cases.iter().map(case_report).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    });
    write_report(report_file, &result).unwrap();
    if config.certify {
        assert!(certified, "physical-HDD Engine certification rejected");
    }
}
