use cognivium_testkit::benchmark::{distribution, paired_change_ci95};
use serde::Serialize;
use serde_json::Value;

use super::{
    plan::{PerformancePlan, Scenario},
    workload::ArmSample,
};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeriesSummary {
    pub scenario: Scenario,
    pub pairs: usize,
    pub reference_wall: Value,
    pub candidate_wall: Value,
    pub reference_cpu: Value,
    pub candidate_cpu: Value,
    pub reference_request_latency: Value,
    pub candidate_request_latency: Value,
    pub wall_change_ci95: Value,
    pub cpu_change_ci95: Value,
    pub wall_p95_ratio: f64,
    pub cpu_p95_ratio: f64,
    pub numeric_passed: bool,
}

pub fn summarize(plan: &PerformancePlan, arms: &[ArmSample]) -> Result<Vec<SeriesSummary>, String> {
    if arms.len() != plan.pairs * Scenario::ALL.len() * 2 {
        return Err("performance evidence has missing or extra arms".into());
    }
    let mut output = Vec::with_capacity(3);
    let mut cursor = 0;
    for scenario in Scenario::ALL {
        let mut reference_wall = Vec::with_capacity(plan.pairs);
        let mut candidate_wall = Vec::with_capacity(plan.pairs);
        let mut reference_cpu = Vec::with_capacity(plan.pairs);
        let mut candidate_cpu = Vec::with_capacity(plan.pairs);
        let mut reference_requests = Vec::new();
        let mut candidate_requests = Vec::new();
        let mut expected_affinity: Option<&str> = None;
        for pair in 0..plan.pairs {
            for candidate in PerformancePlan::order(pair) {
                let sample = &arms[cursor];
                cursor += 1;
                if sample.scenario != scenario
                    || sample.pair != pair
                    || sample.candidate != candidate
                    || sample.operations != plan.operations(scenario)
                    || sample.fresh_crl != scenario.fresh_crl(candidate)
                    || sample.reuse != scenario.reuse(candidate)
                    || sample.wall_ns == 0
                    || sample.cpu.execution_ns == 0
                    || sample.request_latencies_ns.len() != sample.operations
                    || sample.request_latencies_ns.contains(&0)
                    || sample.socket_count != if sample.reuse { 1 } else { sample.operations }
                    || expected_affinity.is_some_and(|value| value != sample.cpu_affinity)
                {
                    return Err("paired performance shape, order or timing is inconsistent".into());
                }
                expected_affinity = Some(&sample.cpu_affinity);
                let requests = if candidate {
                    &mut candidate_requests
                } else {
                    &mut reference_requests
                };
                requests.extend_from_slice(&sample.request_latencies_ns);
                let (wall, cpu) = if candidate {
                    (&mut candidate_wall, &mut candidate_cpu)
                } else {
                    (&mut reference_wall, &mut reference_cpu)
                };
                wall.push(sample.wall_ns / sample.operations as u64);
                cpu.push(sample.cpu.execution_ns / sample.operations as u64);
            }
        }
        output.push(evaluate(
            scenario,
            &reference_wall,
            &candidate_wall,
            &reference_cpu,
            &candidate_cpu,
            &reference_requests,
            &candidate_requests,
        )?);
    }
    Ok(output)
}

pub fn evaluate(
    scenario: Scenario,
    reference_wall: &[u64],
    candidate_wall: &[u64],
    reference_cpu: &[u64],
    candidate_cpu: &[u64],
    reference_requests: &[u64],
    candidate_requests: &[u64],
) -> Result<SeriesSummary, String> {
    let count = reference_wall.len();
    if count == 0
        || [candidate_wall, reference_cpu, candidate_cpu]
            .iter()
            .any(|v| v.len() != count)
        || [reference_wall, candidate_wall, reference_cpu, candidate_cpu]
            .iter()
            .any(|v| v.contains(&0))
        || reference_requests.is_empty()
        || candidate_requests.len() != reference_requests.len()
        || reference_requests.contains(&0)
        || candidate_requests.contains(&0)
    {
        return Err("paired statistics require complete nonzero samples".into());
    }
    let wall_ci = paired_change_ci95(reference_wall, candidate_wall);
    let reference_wall = distribution(reference_wall);
    let candidate_wall_distribution = distribution(candidate_wall);
    let reference_cpu_distribution = distribution(reference_cpu);
    let candidate_cpu_distribution = distribution(candidate_cpu);
    let cpu_ci = paired_change_ci95(reference_cpu, candidate_cpu);
    let reference_request_latency = distribution(reference_requests);
    let candidate_request_latency = distribution(candidate_requests);
    let ratio = |old: &Value, new: &Value| {
        new["p95_ns"].as_u64().unwrap() as f64 / old["p95_ns"].as_u64().unwrap() as f64
    };
    let wall_ratio = ratio(&reference_request_latency, &candidate_request_latency);
    let cpu_ratio = ratio(&reference_cpu_distribution, &candidate_cpu_distribution);
    let passed = match scenario {
        Scenario::HandshakeOneRequest => {
            wall_ci["upper"].as_f64().unwrap() + 1.0 <= 1.25 && wall_ratio <= 1.35
        }
        Scenario::ReusedAuthorizedRequest => {
            wall_ci["upper"].as_f64().unwrap() + 1.0 <= 1.10
                && cpu_ci["upper"].as_f64().unwrap() + 1.0 <= 1.10
                && wall_ratio <= 1.15
        }
        Scenario::ReuseVsReconnect => wall_ratio <= 0.50,
    };
    Ok(SeriesSummary {
        scenario,
        pairs: count,
        reference_wall,
        candidate_wall: candidate_wall_distribution,
        reference_cpu: reference_cpu_distribution,
        candidate_cpu: candidate_cpu_distribution,
        reference_request_latency,
        candidate_request_latency,
        wall_change_ci95: wall_ci,
        cpu_change_ci95: cpu_ci,
        wall_p95_ratio: wall_ratio,
        cpu_p95_ratio: cpu_ratio,
        numeric_passed: passed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn evaluate(
        scenario: Scenario,
        old_wall: &[u64],
        new_wall: &[u64],
        old_cpu: &[u64],
        new_cpu: &[u64],
    ) -> Result<SeriesSummary, String> {
        super::evaluate(
            scenario, old_wall, new_wall, old_cpu, new_cpu, old_wall, new_wall,
        )
    }

    #[test]
    fn request_tail_is_not_replaced_by_batch_average() {
        let old = [100; 100];
        let mut new = old;
        new[90..].fill(200);
        let summary = super::evaluate(
            Scenario::ReusedAuthorizedRequest,
            &[100; 30],
            &[100; 30],
            &[100; 30],
            &[100; 30],
            &old,
            &new,
        )
        .unwrap();
        assert_eq!(summary.wall_p95_ratio, 2.0);
        assert!(!summary.numeric_passed);
        assert!(
            evaluate(
                Scenario::ReusedAuthorizedRequest,
                &[100; 30],
                &[110; 30],
                &[100; 30],
                &[110; 30]
            )
            .unwrap()
            .numeric_passed
        );
    }

    #[test]
    fn frozen_thresholds_reject_cpu_regression_even_when_wall_is_fast() {
        assert!(
            evaluate(
                Scenario::ReusedAuthorizedRequest,
                &[100; 30],
                &[100; 30],
                &[100; 30],
                &[100; 30]
            )
            .unwrap()
            .numeric_passed
        );
        assert!(
            !evaluate(
                Scenario::ReusedAuthorizedRequest,
                &[100; 30],
                &[90; 30],
                &[100; 30],
                &[111; 30]
            )
            .unwrap()
            .numeric_passed
        );
        assert!(
            !evaluate(
                Scenario::HandshakeOneRequest,
                &[100; 30],
                &[126; 30],
                &[100; 30],
                &[100; 30]
            )
            .unwrap()
            .numeric_passed
        );
        assert!(
            evaluate(
                Scenario::ReuseVsReconnect,
                &[100; 30],
                &[50; 30],
                &[100; 30],
                &[90; 30]
            )
            .unwrap()
            .numeric_passed
        );
        assert!(
            !evaluate(
                Scenario::ReuseVsReconnect,
                &[100; 30],
                &[51; 30],
                &[100; 30],
                &[90; 30]
            )
            .unwrap()
            .numeric_passed
        );
    }

    #[test]
    fn incomplete_or_zero_statistics_are_not_certifiable() {
        assert!(evaluate(Scenario::HandshakeOneRequest, &[], &[], &[], &[]).is_err());
        assert!(evaluate(Scenario::HandshakeOneRequest, &[0], &[1], &[1], &[1]).is_err());
        assert!(evaluate(Scenario::HandshakeOneRequest, &[1; 2], &[1], &[1], &[1]).is_err());
    }
}
