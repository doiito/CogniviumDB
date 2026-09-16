#![cfg(feature = "fault-injection")]
//! Opt-in final aggregation of physical HDD, interchange and operational SLO evidence.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use cognivium_testkit::benchmark::replication_hdd::{
    aggregate_components_with_interchange, read_component, read_interchange_receipt,
};
use cognivium_testkit::benchmark::replication_hdd_operational::{
    finalize_production_hdd_certification, read_operational_report, read_selection, read_slo_policy,
};
use cognivium_testkit::benchmark::{report_from_env, write_report};

const X86_REPORT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_X86_64_REPORT";
const ARM64_REPORT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_ARM64_REPORT";
const X86_TO_ARM64_ENV: &str = "COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT";
const ARM64_TO_X86_ENV: &str = "COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT";
const SELECTION_ENV: &str = "COGNIVIUM_REPLICATION_HDD_SELECTION";
const OPERATIONAL_DIR_ENV: &str = "COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR";
const SLO_POLICY_ENV: &str = "COGNIVIUM_REPLICATION_HDD_SLO_POLICY";
const OUTPUT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT";
const ARCHITECTURES: [&str; 2] = ["x86-64", "arm64"];
const CACHES: [&str; 2] = ["warm", "cold"];
const INTERFERENCE: [&str; 3] = ["idle_qd1", "foreground_query_read", "checkpoint_write"];

#[test]
#[ignore = "requires complete dual-native physical-HDD, interchange, scenario and SLO evidence"]
fn aggregate_production_replication_hdd_certification() {
    let x86_path = absolute_regular_file(X86_REPORT_ENV);
    let arm64_path = absolute_regular_file(ARM64_REPORT_ENV);
    let x86_to_arm64_path = absolute_regular_file(X86_TO_ARM64_ENV);
    let arm64_to_x86_path = absolute_regular_file(ARM64_TO_X86_ENV);
    let selection_path = absolute_regular_file(SELECTION_ENV);
    let policy_path = absolute_regular_file(SLO_POLICY_ENV);
    let operational_directory = absolute_exact_report_directory(OPERATIONAL_DIR_ENV);
    let output = new_absolute_output(OUTPUT_ENV);
    assert_ne!(
        output.parent().unwrap(),
        operational_directory,
        "production output must be outside the immutable operational report directory"
    );

    let mut inputs = BTreeSet::new();
    for input in [
        &x86_path,
        &arm64_path,
        &x86_to_arm64_path,
        &arm64_to_x86_path,
        &selection_path,
        &policy_path,
    ] {
        assert!(
            inputs.insert(input.clone()),
            "evidence input paths must be distinct"
        );
        assert_ne!(&output, input, "output must not replace evidence input");
    }

    let x86 = read_component(&x86_path, "x86-64").unwrap();
    let arm64 = read_component(&arm64_path, "arm64").unwrap();
    let x86_to_arm64 = read_interchange_receipt(&x86_to_arm64_path).unwrap();
    let arm64_to_x86 = read_interchange_receipt(&arm64_to_x86_path).unwrap();
    let base =
        aggregate_components_with_interchange(&x86, &arm64, &x86_to_arm64, &arm64_to_x86).unwrap();
    let selection = read_selection(&selection_path).unwrap();
    let policy = read_slo_policy(&policy_path).unwrap();
    let reports = canonical_report_names()
        .into_iter()
        .map(|name| read_operational_report(&operational_directory.join(name)).unwrap())
        .collect::<Vec<_>>();
    let mut certification =
        finalize_production_hdd_certification(base, &selection, &reports, &policy).unwrap();
    let (output_file, environment) = report_from_env(OUTPUT_ENV).unwrap();
    certification["aggregation_environment"] = environment;
    write_report(output_file, &certification).unwrap();
}

fn absolute_regular_file(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be an absolute path");
    let metadata = fs::symlink_metadata(&path).unwrap();
    assert!(
        metadata.is_file() && !metadata.file_type().is_symlink(),
        "{variable} must be a regular non-symlink file"
    );
    path.canonicalize().unwrap()
}

fn absolute_exact_report_directory(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be an absolute path");
    let metadata = fs::symlink_metadata(&path).unwrap();
    assert!(
        metadata.is_dir() && !metadata.file_type().is_symlink(),
        "{variable} must be a regular non-symlink directory"
    );
    let expected = canonical_report_names()
        .into_iter()
        .collect::<BTreeSet<_>>();
    let actual = fs::read_dir(&path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = fs::symlink_metadata(entry.path()).unwrap();
            assert!(
                metadata.is_file() && !metadata.file_type().is_symlink(),
                "operational report directory may contain only regular files"
            );
            entry.file_name().into_string().unwrap()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        actual, expected,
        "operational report directory is not canonical"
    );
    path.canonicalize().unwrap()
}

fn new_absolute_output(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be an absolute path");
    assert!(!path.exists(), "production report must be create-new");
    let parent = path.parent().unwrap().canonicalize().unwrap();
    parent.join(path.file_name().unwrap())
}

fn canonical_report_names() -> Vec<String> {
    let mut names = Vec::with_capacity(12);
    for architecture in ARCHITECTURES {
        for cache in CACHES {
            for interference in INTERFERENCE {
                names.push(format!("{architecture}-{cache}-{interference}.json"));
            }
        }
    }
    names
}

#[test]
fn operational_report_file_names_are_complete_and_unique() {
    let names = canonical_report_names();
    assert_eq!(names.len(), 12);
    assert_eq!(names.iter().collect::<BTreeSet<_>>().len(), names.len());
    assert!(names.contains(&"x86-64-cold-checkpoint_write.json".to_owned()));
    assert!(names.contains(&"arm64-warm-foreground_query_read.json".to_owned()));
}
