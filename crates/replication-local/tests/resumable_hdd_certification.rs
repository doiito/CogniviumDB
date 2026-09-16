#![cfg(feature = "fault-injection")]
//! Opt-in fail-closed aggregation of two native physical-HDD component reports.

use std::path::{Path, PathBuf};

use cognivium_testkit::benchmark::replication_hdd::{
    aggregate_components_with_interchange, read_component, read_interchange_receipt,
};
use cognivium_testkit::benchmark::{report_from_env, write_report};

const X86_REPORT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_X86_64_REPORT";
const ARM64_REPORT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_ARM64_REPORT";
const OUTPUT_ENV: &str = "COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT";
const X86_TO_ARM64_ENV: &str = "COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT";
const ARM64_TO_X86_ENV: &str = "COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT";

#[test]
#[ignore = "requires independent native x86-64 and ARM64 physical-HDD component reports"]
fn aggregate_native_replication_hdd_components() {
    let x86_path = absolute_input(X86_REPORT_ENV);
    let arm64_path = absolute_input(ARM64_REPORT_ENV);
    assert_ne!(
        x86_path, arm64_path,
        "component reports must be distinct files"
    );
    let output = PathBuf::from(std::env::var(OUTPUT_ENV).unwrap());
    assert!(
        output.is_absolute(),
        "aggregate report path must be absolute"
    );
    assert!(
        output != x86_path && output != arm64_path,
        "aggregate output must not replace an input component"
    );
    let x86_to_arm64_path = absolute_input(X86_TO_ARM64_ENV);
    let arm64_to_x86_path = absolute_input(ARM64_TO_X86_ENV);
    assert_ne!(
        x86_to_arm64_path, arm64_to_x86_path,
        "interchange receipts must be distinct"
    );
    assert!(
        output != x86_to_arm64_path && output != arm64_to_x86_path,
        "aggregate output must not replace an interchange receipt"
    );
    let x86 = read_component(&x86_path, "x86-64").unwrap();
    let arm64 = read_component(&arm64_path, "arm64").unwrap();
    let x86_to_arm64 = read_interchange_receipt(&x86_to_arm64_path).unwrap();
    let arm64_to_x86 = read_interchange_receipt(&arm64_to_x86_path).unwrap();
    let mut aggregate =
        aggregate_components_with_interchange(&x86, &arm64, &x86_to_arm64, &arm64_to_x86).unwrap();
    let (output_file, environment) = report_from_env(OUTPUT_ENV).unwrap();
    aggregate["aggregation_environment"] = environment;
    write_report(output_file, &aggregate).unwrap();
}

fn absolute_input(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be an absolute path");
    canonical_regular_file(&path)
}

fn canonical_regular_file(path: &Path) -> PathBuf {
    let metadata = std::fs::symlink_metadata(path).unwrap();
    assert!(
        metadata.is_file() && !metadata.file_type().is_symlink(),
        "component input must be a regular non-symlink file"
    );
    path.canonicalize().unwrap()
}
