//! Strict aggregation for native resumable-replication HDD component reports.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;

use serde_json::{Value, json};

const MAX_REPORT_BYTES: u64 = 512 * 1024 * 1024;
const MAX_RECEIPT_BYTES: u64 = 2 * 1024 * 1024;
const INTERCHANGE_PREFIX_PAGES: u64 = 3;
const INTERCHANGE_RESUMED_PAGES: u64 = 3;
const INTERCHANGE_RECORDS_PER_PACKAGE: u64 = 6;
const MIN_SAMPLES: usize = 30;
const MIN_DECODED_PACKAGE_BYTES: u64 = 1024 * 1024 * 1024;
const PAGE_BYTES: [u64; 6] = [16_384, 65_536, 262_144, 1_048_576, 4_194_304, 16_777_216];
const MAX_RECORD_PAGE_BYTES: u64 = 67_108_880;
const CODECS: [&str; 3] = ["raw", "adaptive_lz4_fast", "adaptive_zstd_level1"];
const DATASETS: [&str; 3] = ["low_entropy", "mixed", "high_entropy"];
const ARMS: [&str; 6] = [
    "final_sync",
    "resumable",
    "resume_25",
    "resume_50",
    "resume_75",
    "resume_unledgered_tail",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComponentEvidence {
    pub architecture: String,
    pub source_revision: String,
    pub report_digest: String,
    pub package_matrix_digest: String,
    pub samples_per_case: usize,
    pub case_count: usize,
    packages: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterchangeReceiptEvidence {
    pub source_revision: String,
    pub producer_architecture: String,
    pub consumer_architecture: String,
    pub fixture_tree_digest: Value,
    pub complete_package_digest: Value,
    pub interrupted_package_digest: Value,
}

pub fn read_component(path: &Path, expected_architecture: &str) -> io::Result<ComponentEvidence> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() > MAX_REPORT_BYTES
    {
        return Err(invalid("component report must be a bounded regular file"));
    }
    let bytes = fs::read(path)?;
    let report_digest = blake3::hash(&bytes).to_hex().to_string();
    let report: Value = serde_json::from_slice(&bytes).map_err(invalid)?;
    validate_component(&report, expected_architecture, report_digest)
}

pub fn read_interchange_receipt(path: &Path) -> io::Result<InterchangeReceiptEvidence> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() > MAX_RECEIPT_BYTES
    {
        return Err(invalid(
            "interchange receipt must be a bounded regular file",
        ));
    }
    let receipt: Value = serde_json::from_slice(&fs::read(path)?).map_err(invalid)?;
    if require_u64(&receipt, "schema_version")? != 1
        || require_string(&receipt, "gate")? != "replication_native_artifact_consumption"
        || require_string(&receipt, "status")? != "consumed_and_resumed"
        || require_u64(&receipt, "verified_prefix_pages")? != INTERCHANGE_PREFIX_PAGES
        || require_u64(&receipt, "resumed_pages")? != INTERCHANGE_RESUMED_PAGES
        || require_u64(&receipt, "resumed_encoded_bytes")? == 0
        || require_u64(&receipt, "complete_records")? != INTERCHANGE_RECORDS_PER_PACKAGE
        || require_u64(&receipt, "interrupted_records")? != INTERCHANGE_RECORDS_PER_PACKAGE
    {
        return Err(invalid(
            "interchange receipt identity or coverage is invalid",
        ));
    }
    let source_revision = require_string(&receipt, "source_revision")?.to_owned();
    validate_revision(&source_revision)?;
    let fixture_tree_digest = field(&receipt, "input_fixture_tree_digest")?.clone();
    let complete_package_digest = field(&receipt, "complete_package_digest")?.clone();
    let interrupted_package_digest = field(&receipt, "interrupted_package_digest")?.clone();
    validate_digest(&fixture_tree_digest)?;
    validate_digest(&complete_package_digest)?;
    validate_digest(&interrupted_package_digest)?;
    if complete_package_digest == interrupted_package_digest {
        return Err(invalid(
            "interchange receipt package digests must be distinct",
        ));
    }
    let producer_architecture = require_string(&receipt, "producer_architecture")?.to_owned();
    let consumer_architecture = require_string(&receipt, "consumer_architecture")?.to_owned();
    if !matches!(producer_architecture.as_str(), "x86-64" | "arm64")
        || !matches!(consumer_architecture.as_str(), "x86-64" | "arm64")
        || producer_architecture == consumer_architecture
    {
        return Err(invalid("interchange receipt architectures are invalid"));
    }
    Ok(InterchangeReceiptEvidence {
        source_revision,
        producer_architecture,
        consumer_architecture,
        fixture_tree_digest,
        complete_package_digest,
        interrupted_package_digest,
    })
}

pub fn aggregate_components(
    x86: &ComponentEvidence,
    arm64: &ComponentEvidence,
) -> io::Result<Value> {
    if x86.architecture != "x86-64" || arm64.architecture != "arm64" {
        return Err(invalid("component architectures are not complementary"));
    }
    if x86.source_revision != arm64.source_revision {
        return Err(invalid("component source revisions differ"));
    }
    if x86.samples_per_case != arm64.samples_per_case || x86.case_count != arm64.case_count {
        return Err(invalid("component matrix shapes differ"));
    }
    if x86.packages != arm64.packages {
        return Err(invalid(
            "cross-architecture package digests differ for the same deterministic cases",
        ));
    }
    if x86.package_matrix_digest != arm64.package_matrix_digest {
        return Err(invalid("component package matrix proofs differ"));
    }
    Ok(json!({
        "schema_version": 1,
        "gate": "replication_resumable_hdd_dual_native",
        "status": "dual_native_component_passed",
        "source_revision": x86.source_revision,
        "samples_per_case": x86.samples_per_case,
        "case_count_per_architecture": x86.case_count,
        "package_matrix_digest": x86.package_matrix_digest,
        "components": {
            "x86_64": {"report_blake3": x86.report_digest},
            "arm64": {"report_blake3": arm64.report_digest},
        },
        "production_hdd_certified": false,
        "remaining_gates": [
            "bidirectional artifact consumption evidence",
            "separate controlled warm and cold cache reports",
            "idle QD1, foreground query-read and checkpoint-write interference reports",
            "configured deployment SLO threshold evaluation"
        ]
    }))
}

pub fn aggregate_components_with_interchange(
    x86: &ComponentEvidence,
    arm64: &ComponentEvidence,
    x86_to_arm64: &InterchangeReceiptEvidence,
    arm64_to_x86: &InterchangeReceiptEvidence,
) -> io::Result<Value> {
    let mut aggregate = aggregate_components(x86, arm64)?;
    validate_direction(x86_to_arm64, "x86-64", "arm64", &x86.source_revision)?;
    validate_direction(arm64_to_x86, "arm64", "x86-64", &x86.source_revision)?;
    if x86_to_arm64.fixture_tree_digest == arm64_to_x86.fixture_tree_digest {
        return Err(invalid("interchange directions reused one fixture tree"));
    }
    aggregate["artifact_interchange"] = json!({
        "status":"bidirectional_consumption_passed",
        "x86_64_to_arm64":receipt_summary(x86_to_arm64),
        "arm64_to_x86_64":receipt_summary(arm64_to_x86),
    });
    aggregate["remaining_gates"] = json!([
        "separate controlled warm and cold cache reports",
        "idle QD1, foreground query-read and checkpoint-write interference reports",
        "configured deployment SLO threshold evaluation"
    ]);
    Ok(aggregate)
}

fn validate_direction(
    receipt: &InterchangeReceiptEvidence,
    producer: &str,
    consumer: &str,
    source_revision: &str,
) -> io::Result<()> {
    if receipt.producer_architecture != producer
        || receipt.consumer_architecture != consumer
        || receipt.source_revision != source_revision
    {
        return Err(invalid("interchange direction or source revision differs"));
    }
    Ok(())
}

fn receipt_summary(receipt: &InterchangeReceiptEvidence) -> Value {
    json!({
        "fixture_tree_digest":receipt.fixture_tree_digest,
        "complete_package_digest":receipt.complete_package_digest,
        "interrupted_package_digest":receipt.interrupted_package_digest,
    })
}

fn validate_component(
    report: &Value,
    expected_architecture: &str,
    report_digest: String,
) -> io::Result<ComponentEvidence> {
    if !matches!(expected_architecture, "x86-64" | "arm64") {
        return Err(invalid("expected architecture is unsupported"));
    }
    require_u64(report, "schema_version")?
        .eq(&2)
        .then_some(())
        .ok_or_else(|| invalid("component schema is not version 2"))?;
    require_string(report, "benchmark")?
        .eq("replication_resumable_hdd_paired_matrix")
        .then_some(())
        .ok_or_else(|| invalid("component benchmark identity differs"))?;
    require_string(report, "evidence_class")?
        .eq("native_physical_hdd_component")
        .then_some(())
        .ok_or_else(|| invalid("component is not physical-HDD evidence"))?;
    if require_bool(report, "source_dirty")? {
        return Err(invalid("component source revision is dirty"));
    }
    require_empty_array(report, "physical_hdd_rejections")?;
    require_empty_array(report, "platform_rejections")?;
    require_empty_array(report, "certification_rejections")?;
    if !require_bool(report, "include_maximum_atomic_record")? {
        return Err(invalid("component omits the maximum atomic record"));
    }
    let native = field(report, "native_architecture")?;
    if !require_bool(native, "native")?
        || require_string(native, "normalized_target")? != expected_architecture
        || require_string(native, "normalized_kernel")? != expected_architecture
        || require_string(native, "normalized_rust_host")? != expected_architecture
    {
        return Err(invalid(
            "component is not native on the expected architecture",
        ));
    }
    require_exact_u64_array(report, "page_bytes", &PAGE_BYTES)?;
    require_exact_string_array(report, "requested_codecs", &CODECS)?;
    require_exact_string_array(report, "datasets", &DATASETS)?;
    let samples_per_case =
        usize::try_from(require_u64(report, "samples_per_case")?).map_err(invalid)?;
    if samples_per_case < MIN_SAMPLES
        || require_u64(report, "decoded_package_bytes")? < MIN_DECODED_PACKAGE_BYTES
    {
        return Err(invalid(
            "component sample or package bound is below certification policy",
        ));
    }
    let cases = require_array(report, "cases")?;
    let expected_case_count = (PAGE_BYTES.len() + 1) * CODECS.len() * DATASETS.len();
    if cases.len() != expected_case_count {
        return Err(invalid("component case count is incomplete"));
    }
    let mut case_keys = BTreeSet::new();
    let mut packages = BTreeMap::new();
    for case in cases {
        let page_bytes = require_u64(case, "page_bytes")?;
        let maximum = require_bool(case, "maximum_atomic_record")?;
        if (maximum && page_bytes != MAX_RECORD_PAGE_BYTES)
            || (!maximum && !PAGE_BYTES.contains(&page_bytes))
        {
            return Err(invalid("component case page shape is invalid"));
        }
        if require_u64(case, "decoded_payload_bytes")? < MIN_DECODED_PACKAGE_BYTES {
            return Err(invalid("component case decoded payload is too small"));
        }
        let codec = require_string(case, "requested_codec")?;
        let dataset = require_string(case, "dataset")?;
        if !CODECS.contains(&codec) || !DATASETS.contains(&dataset) {
            return Err(invalid("component codec or entropy class is unknown"));
        }
        let case_key = format!("{maximum}:{page_bytes}:{codec}:{dataset}");
        if !case_keys.insert(case_key.clone()) {
            return Err(invalid("component contains a duplicate case"));
        }
        let raw_samples = require_array(case, "raw_samples")?;
        if raw_samples.len() != samples_per_case {
            return Err(invalid("component case has the wrong raw sample count"));
        }
        for (sample_index, sample) in raw_samples.iter().enumerate() {
            if require_u64(sample, "sample")? != sample_index as u64 {
                return Err(invalid("component sample ordinal is noncanonical"));
            }
            let package = field(sample, "package_digest")?.clone();
            validate_digest(&package)?;
            let arms = require_array(sample, "arm_order_and_measurements")?;
            let mut seen_arms = BTreeSet::new();
            for arm in arms {
                let name = require_string(arm, "arm")?;
                if !ARMS.contains(&name) || !seen_arms.insert(name) {
                    return Err(invalid("component sample arm matrix is invalid"));
                }
                let measurement = field(arm, "measurement")?;
                if require_u64(measurement, "total_ns")? == 0
                    || require_u64(measurement, "verify_ns")? == 0
                {
                    return Err(invalid("component contains a zero duration"));
                }
                let retransmitted = require_u64(measurement, "retransmitted_encoded_bytes")?;
                if (name == "resume_unledgered_tail") != (retransmitted > 0) {
                    return Err(invalid(
                        "component retransmission evidence disagrees with its arm",
                    ));
                }
            }
            if seen_arms.len() != ARMS.len() {
                return Err(invalid("component sample is missing an arm"));
            }
            packages.insert(format!("{case_key}:{sample_index}"), package);
        }
        validate_summary(case, samples_per_case)?;
    }
    let source_revision = require_string(report, "source_revision")?.to_owned();
    validate_revision(&source_revision)?;
    let mut matrix_hasher = blake3::Hasher::new();
    for (key, digest) in &packages {
        matrix_hasher.update(key.as_bytes());
        matrix_hasher.update(&serde_json::to_vec(digest).map_err(invalid)?);
    }
    Ok(ComponentEvidence {
        architecture: expected_architecture.to_owned(),
        source_revision,
        report_digest,
        package_matrix_digest: matrix_hasher.finalize().to_hex().to_string(),
        samples_per_case,
        case_count: cases.len(),
        packages,
    })
}

fn validate_summary(case: &Value, samples: usize) -> io::Result<()> {
    let summary = field(case, "summary")?;
    for arm in ARMS {
        let distribution = field(summary, arm)?;
        let values = require_array(distribution, "samples_ns")?;
        if values.len() != samples
            || values
                .iter()
                .any(|value| value.as_u64().is_none_or(|v| v == 0))
        {
            return Err(invalid(
                "component summary samples are missing, zero or malformed",
            ));
        }
    }
    Ok(())
}

fn validate_digest(value: &Value) -> io::Result<()> {
    if require_string(value, "algorithm")? != "blake3"
        || require_string(value, "value")?.len() != 64
        || !require_string(value, "value")?
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid("component package digest is invalid"));
    }
    Ok(())
}

fn validate_revision(value: &str) -> io::Result<()> {
    if value.len() != 40
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid(
            "component source revision is not a lowercase full Git SHA-1",
        ));
    }
    Ok(())
}

fn field<'a>(value: &'a Value, name: &str) -> io::Result<&'a Value> {
    value
        .as_object()
        .and_then(|object| object.get(name))
        .ok_or_else(|| invalid(format!("missing object field {name}")))
}

fn require_string<'a>(value: &'a Value, name: &str) -> io::Result<&'a str> {
    field(value, name)?
        .as_str()
        .ok_or_else(|| invalid(format!("field {name} is not a string")))
}

fn require_u64(value: &Value, name: &str) -> io::Result<u64> {
    field(value, name)?
        .as_u64()
        .ok_or_else(|| invalid(format!("field {name} is not u64")))
}

fn require_bool(value: &Value, name: &str) -> io::Result<bool> {
    field(value, name)?
        .as_bool()
        .ok_or_else(|| invalid(format!("field {name} is not bool")))
}

fn require_array<'a>(value: &'a Value, name: &str) -> io::Result<&'a Vec<Value>> {
    field(value, name)?
        .as_array()
        .ok_or_else(|| invalid(format!("field {name} is not an array")))
}

fn require_empty_array(value: &Value, name: &str) -> io::Result<()> {
    require_array(value, name)?
        .is_empty()
        .then_some(())
        .ok_or_else(|| invalid(format!("field {name} contains rejections")))
}

fn require_exact_u64_array(value: &Value, name: &str, expected: &[u64]) -> io::Result<()> {
    let actual = require_array(value, name)?
        .iter()
        .map(|value| value.as_u64())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid(format!("field {name} contains a non-u64")))?;
    (actual == expected)
        .then_some(())
        .ok_or_else(|| invalid(format!("field {name} is incomplete or noncanonical")))
}

fn require_exact_string_array(value: &Value, name: &str, expected: &[&str]) -> io::Result<()> {
    let actual = require_array(value, name)?
        .iter()
        .map(Value::as_str)
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid(format!("field {name} contains a non-string")))?;
    (actual == expected)
        .then_some(())
        .ok_or_else(|| invalid(format!("field {name} is incomplete or noncanonical")))
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn complete_dual_native_matrix_passes_only_component_scope() {
        let x86 = validate_component(&fixture("x86-64"), "x86-64", "x86-report".into()).unwrap();
        let arm = validate_component(&fixture("arm64"), "arm64", "arm-report".into()).unwrap();
        let aggregate = aggregate_components(&x86, &arm).unwrap();
        assert_eq!(aggregate["status"], "dual_native_component_passed");
        assert_eq!(aggregate["production_hdd_certified"], false);
        assert_eq!(aggregate["case_count_per_architecture"], 63);
        assert_eq!(aggregate["remaining_gates"].as_array().unwrap().len(), 4);
        let x86_to_arm = receipt("x86-64", "arm64", b'x');
        let arm_to_x86 = receipt("arm64", "x86-64", b'y');
        let aggregate =
            aggregate_components_with_interchange(&x86, &arm, &x86_to_arm, &arm_to_x86).unwrap();
        assert_eq!(
            aggregate["artifact_interchange"]["status"],
            "bidirectional_consumption_passed"
        );
        assert_eq!(aggregate["remaining_gates"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn dirty_wrong_architecture_incomplete_and_digest_drift_fail_closed() {
        let mut report = fixture("x86-64");
        report["source_dirty"] = json!(true);
        assert!(validate_component(&report, "x86-64", "digest".into()).is_err());

        let report = fixture("arm64");
        assert!(validate_component(&report, "x86-64", "digest".into()).is_err());

        let mut report = fixture("x86-64");
        report["cases"].as_array_mut().unwrap().pop();
        assert!(validate_component(&report, "x86-64", "digest".into()).is_err());

        let x86 = validate_component(&fixture("x86-64"), "x86-64", "x86".into()).unwrap();
        let mut arm_report = fixture("arm64");
        arm_report["cases"][0]["raw_samples"][0]["package_digest"]["value"] = json!("b".repeat(64));
        let arm = validate_component(&arm_report, "arm64", "arm".into()).unwrap();
        assert!(aggregate_components(&x86, &arm).is_err());

        let wrong_direction = receipt("arm64", "x86-64", b'x');
        let reverse = receipt("arm64", "x86-64", b'y');
        assert!(
            aggregate_components_with_interchange(&x86, &arm, &wrong_direction, &reverse).is_err()
        );
    }

    #[test]
    fn interchange_receipt_file_is_strict_and_symlink_safe() {
        let directory = tempdir().unwrap();
        let receipt_path = directory.path().join("receipt.json");
        let value = receipt_value("x86-64", "arm64", b'x');
        fs::write(&receipt_path, serde_json::to_vec(&value).unwrap()).unwrap();

        let receipt = read_interchange_receipt(&receipt_path).unwrap();
        assert_eq!(receipt.producer_architecture, "x86-64");
        assert_eq!(receipt.consumer_architecture, "arm64");

        let invalid_path = directory.path().join("invalid.json");
        let mut invalid_value = value;
        invalid_value["resumed_pages"] = json!(0);
        fs::write(&invalid_path, serde_json::to_vec(&invalid_value).unwrap()).unwrap();
        assert!(read_interchange_receipt(&invalid_path).is_err());

        #[cfg(unix)]
        {
            let symlink_path = directory.path().join("receipt-link.json");
            std::os::unix::fs::symlink(&receipt_path, &symlink_path).unwrap();
            assert!(read_interchange_receipt(&symlink_path).is_err());
        }
    }

    fn fixture(architecture: &str) -> Value {
        let mut cases = Vec::new();
        for (maximum, page_bytes) in PAGE_BYTES
            .into_iter()
            .map(|value| (false, value))
            .chain([(true, MAX_RECORD_PAGE_BYTES)])
        {
            for codec in CODECS {
                for dataset in DATASETS {
                    let mut raw_samples = Vec::new();
                    let mut summary = serde_json::Map::new();
                    for arm in ARMS {
                        summary.insert(arm.into(), json!({"samples_ns": vec![1_u64; MIN_SAMPLES]}));
                    }
                    for sample in 0..MIN_SAMPLES {
                        let digest = blake3::hash(
                            format!("{maximum}:{page_bytes}:{codec}:{dataset}:{sample}").as_bytes(),
                        )
                        .to_hex()
                        .to_string();
                        raw_samples.push(json!({
                            "sample": sample,
                            "package_digest": {"algorithm":"blake3", "value":digest},
                            "arm_order_and_measurements": ARMS.iter().map(|arm| json!({
                                "arm":arm,
                                "measurement":{
                                    "total_ns":1,
                                    "verify_ns":1,
                                    "retransmitted_encoded_bytes":if *arm == "resume_unledgered_tail" {1} else {0}
                                }
                            })).collect::<Vec<_>>()
                        }));
                    }
                    cases.push(json!({
                        "page_bytes":page_bytes,
                        "maximum_atomic_record":maximum,
                        "decoded_payload_bytes":MIN_DECODED_PACKAGE_BYTES,
                        "requested_codec":codec,
                        "dataset":dataset,
                        "raw_samples":raw_samples,
                        "summary":summary,
                    }));
                }
            }
        }
        json!({
            "schema_version":2,
            "benchmark":"replication_resumable_hdd_paired_matrix",
            "evidence_class":"native_physical_hdd_component",
            "source_dirty":false,
            "source_revision":"a".repeat(40),
            "physical_hdd_rejections":[],
            "platform_rejections":[],
            "certification_rejections":[],
            "include_maximum_atomic_record":true,
            "native_architecture":{
                "native":true,
                "normalized_target":architecture,
                "normalized_kernel":architecture,
                "normalized_rust_host":architecture,
            },
            "page_bytes":PAGE_BYTES,
            "requested_codecs":CODECS,
            "datasets":DATASETS,
            "samples_per_case":MIN_SAMPLES,
            "decoded_package_bytes":MIN_DECODED_PACKAGE_BYTES,
            "cases":cases,
        })
    }

    fn receipt(
        producer_architecture: &str,
        consumer_architecture: &str,
        tree_seed: u8,
    ) -> InterchangeReceiptEvidence {
        let digest = |seed| json!({"algorithm":"blake3", "value":blake3::hash(&[seed]).to_hex().to_string()});
        InterchangeReceiptEvidence {
            source_revision: "a".repeat(40),
            producer_architecture: producer_architecture.into(),
            consumer_architecture: consumer_architecture.into(),
            fixture_tree_digest: digest(tree_seed),
            complete_package_digest: digest(tree_seed.wrapping_add(1)),
            interrupted_package_digest: digest(tree_seed.wrapping_add(2)),
        }
    }

    fn receipt_value(
        producer_architecture: &str,
        consumer_architecture: &str,
        tree_seed: u8,
    ) -> Value {
        let receipt = receipt(producer_architecture, consumer_architecture, tree_seed);
        json!({
            "schema_version": 1,
            "gate": "replication_native_artifact_consumption",
            "status": "consumed_and_resumed",
            "source_revision": receipt.source_revision,
            "producer_architecture": receipt.producer_architecture,
            "consumer_architecture": receipt.consumer_architecture,
            "input_fixture_tree_digest": receipt.fixture_tree_digest,
            "complete_package_digest": receipt.complete_package_digest,
            "interrupted_package_digest": receipt.interrupted_package_digest,
            "verified_prefix_pages": 3,
            "resumed_pages": 3,
            "resumed_encoded_bytes": 4096,
            "complete_records": 6,
            "interrupted_records": 6,
        })
    }
}
