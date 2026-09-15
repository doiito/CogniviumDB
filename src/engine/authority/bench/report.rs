use serde_json::{Value, json};

use cognivium_testkit::benchmark::{distribution, paired_change_ci95, thread_schedstat_report};

use super::config::{BenchConfig, CodecArm};
use super::sample::{CaseResult, ExecutionArm};
use super::workload::WorkloadCase;

pub(super) fn case_report(case: &CaseResult) -> Value {
    let arms = ExecutionArm::ALL.map(|arm| {
        let samples = &case.arms[arm.index()];
        let wall = samples
            .iter()
            .map(|sample| sample.wall_ns)
            .collect::<Vec<_>>();
        let cpu = samples.iter().map(|sample| sample.cpu).collect::<Vec<_>>();
        json!({
            "arm":arm.name(),
            "wall":distribution(&wall),
            "thread_schedstat":thread_schedstat_report(&cpu),
            "block_read_sectors":samples.iter().map(|sample| sample.block_read_sectors).collect::<Vec<_>>(),
            "samples":samples.iter().map(|sample| &sample.report).collect::<Vec<_>>(),
        })
    });
    let baseline = walls(case, ExecutionArm::AuthorityBaseline);
    let typed = walls(case, ExecutionArm::StorageTyped);
    json!({
        "case":case.case.name(),
        "tenant":case.case.tenant(),
        "historical":case.case.historical(),
        "ordered_projection":case.case.ordered(),
        "arms":arms,
        "typed_relative_to_authority_ci95":paired_change_ci95(&baseline, &typed),
        "typed_p95_relative":ratio(percentile(&typed, 95), percentile(&baseline, 95)),
        "typed_p99_relative":ratio(percentile(&typed, 99), percentile(&baseline, 99)),
    })
}

pub(super) fn codec_comparisons(results: &[(CodecArm, Value, Vec<CaseResult>)]) -> Vec<Value> {
    let raw = &results[CodecArm::Raw.index()];
    [CodecArm::Lz4, CodecArm::Zstd]
        .into_iter()
        .map(|codec| {
            let candidate = &results[codec.index()];
            let cases = raw
                .2
                .iter()
                .zip(&candidate.2)
                .map(|(raw_case, candidate_case)| {
                    assert_eq!(raw_case.case, candidate_case.case);
                    let raw_typed = walls(raw_case, ExecutionArm::StorageTyped);
                    let candidate_typed = walls(candidate_case, ExecutionArm::StorageTyped);
                    json!({
                        "case":raw_case.case.name(),
                        "typed_wall_relative_to_raw_ci95":paired_change_ci95(&raw_typed, &candidate_typed),
                    })
                })
                .collect::<Vec<_>>();
            json!({
                "codec":codec.name(),
                "base_directory_byte_reduction":reduction(
                    json_u64(&raw.1, "base_directory_bytes"),
                    json_u64(&candidate.1, "base_directory_bytes"),
                ),
                "current_directory_byte_reduction":reduction(
                    json_u64(&raw.1, "current_directory_bytes"),
                    json_u64(&candidate.1, "current_directory_bytes"),
                ),
                "cases":cases,
            })
        })
        .collect()
}

pub(super) fn certification_verdict(
    config: &BenchConfig,
    results: &[(CodecArm, Value, Vec<CaseResult>)],
) -> (bool, Vec<String>) {
    if !config.certify {
        return (
            false,
            vec!["physical HDD certification was not requested".into()],
        );
    }
    let mut reasons = config.infrastructure_rejections.clone();
    let Some(candidate) = config.candidate_codec else {
        reasons.push("certification codec is unavailable".into());
        return (false, reasons);
    };
    let selected = &results[candidate.index()];
    for case in &selected.2 {
        let baseline = walls(case, ExecutionArm::AuthorityBaseline);
        let typed = walls(case, ExecutionArm::StorageTyped);
        if percentile(&typed, 95) as f64 / percentile(&baseline, 95) as f64 > 1.03 {
            reasons.push(format!("{} typed P95 regresses over 3%", case.case.name()));
        }
        if percentile(&typed, 99) as f64 / percentile(&baseline, 99) as f64 > 1.05 {
            reasons.push(format!("{} typed P99 regresses over 5%", case.case.name()));
        }
    }
    let primary = selected
        .2
        .iter()
        .find(|case| case.case == WorkloadCase::MixedCurrentCompressible)
        .expect("primary certification case exists");
    let baseline = walls(primary, ExecutionArm::AuthorityBaseline);
    let typed = walls(primary, ExecutionArm::StorageTyped);
    let interval = paired_change_ci95(&baseline, &typed);
    if interval["mean_relative_change"].as_f64().unwrap() > -0.10
        || interval["upper"].as_f64().unwrap() >= 0.0
    {
        reasons.push(
            "mixed current typed query does not improve at least 10% with a below-zero interval"
                .into(),
        );
    }
    let device_reads = selected
        .2
        .iter()
        .flat_map(|case| &case.arms[ExecutionArm::StorageTyped.index()])
        .try_fold(0_u64, |total, sample| {
            total.checked_add(sample.block_read_sectors?)
        });
    if device_reads.is_none_or(|sectors| sectors == 0) {
        reasons.push("typed samples have no complete non-zero leaf-device read evidence".into());
    }
    if candidate != CodecArm::Raw {
        let raw_bytes = json_u64(&results[CodecArm::Raw.index()].1, "base_directory_bytes");
        let selected_bytes = json_u64(&selected.1, "base_directory_bytes");
        if reduction(raw_bytes, selected_bytes) < 0.10 {
            reasons.push("selected compressed codec reduces Base bytes by less than 10%".into());
        }
    }
    (reasons.is_empty(), reasons)
}

fn walls(case: &CaseResult, arm: ExecutionArm) -> Vec<u64> {
    case.arms[arm.index()]
        .iter()
        .map(|sample| sample.wall_ns)
        .collect()
}

fn percentile(values: &[u64], percent: usize) -> u64 {
    let mut values = values.to_vec();
    values.sort_unstable();
    values[(values.len() * percent).div_ceil(100) - 1]
}

fn ratio(value: u64, baseline: u64) -> f64 {
    value as f64 / baseline as f64
}

fn reduction(baseline: u64, candidate: u64) -> f64 {
    1.0 - candidate as f64 / baseline as f64
}

fn json_u64(value: &Value, field: &str) -> u64 {
    value[field]
        .as_u64()
        .unwrap_or_else(|| panic!("fixture report field {field} must be u64"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_and_reduction_are_directional() {
        assert_eq!(percentile(&[5, 1, 4, 2, 3], 95), 5);
        assert_eq!(reduction(100, 75), 0.25);
        assert_eq!(ratio(90, 100), 0.9);
    }
}
