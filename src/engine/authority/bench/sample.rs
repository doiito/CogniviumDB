use std::time::{Duration, Instant};

use cognivium_testkit::benchmark::block_device::{BlockStatSnapshot, KERNEL_SECTOR_BYTES};
use cognivium_testkit::benchmark::{
    ProcessIoCounters, ThreadSchedstat, current_thread_schedstat, process_io_counters,
    thread_schedstat_delta,
};
use serde_json::{Value, json};

use super::super::*;
use super::config::BenchConfig;
use super::workload::{Fixture, WorkloadCase};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExecutionArm {
    AuthorityBaseline,
    StorageTyped,
}

impl ExecutionArm {
    pub(super) const ALL: [Self; 2] = [Self::AuthorityBaseline, Self::StorageTyped];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::AuthorityBaseline => "authority_baseline",
            Self::StorageTyped => "storage_typed",
        }
    }

    pub(super) const fn index(self) -> usize {
        match self {
            Self::AuthorityBaseline => 0,
            Self::StorageTyped => 1,
        }
    }
}

pub(super) struct Sample {
    pub(super) wall_ns: u64,
    pub(super) cpu: ThreadSchedstat,
    pub(super) block_read_sectors: Option<u64>,
    pub(super) digest: String,
    pub(super) report: Value,
}

pub(super) struct CaseResult {
    pub(super) case: WorkloadCase,
    pub(super) arms: [Vec<Sample>; 2],
}

struct MeasuredResponse {
    rows: Vec<serde_json::Value>,
    snapshot_seq: u64,
    actual_access_operator: Option<PhysicalOperator>,
    scanned_rows: usize,
    filtered_rows: usize,
    storage_typed_scan: Option<StorageTypedScanTrace>,
    degraded: bool,
}

pub(super) fn run_case(config: &BenchConfig, fixture: &Fixture, case: WorkloadCase) -> CaseResult {
    let request = fixture.request(case);
    let baseline = execute(
        config,
        fixture,
        case,
        &request,
        ExecutionArm::AuthorityBaseline,
    );
    let typed = execute(config, fixture, case, &request, ExecutionArm::StorageTyped);
    assert_eq!(baseline.digest, typed.digest, "warm-up oracle mismatch");

    let mut arms: [Vec<Sample>; 2] = std::array::from_fn(|_| Vec::with_capacity(config.samples));
    let mut expected_digest = None;
    for pair in 0..config.samples {
        for position in 0..ExecutionArm::ALL.len() {
            let arm = ExecutionArm::ALL[(pair + position) % ExecutionArm::ALL.len()];
            let sample = execute(config, fixture, case, &request, arm);
            if let Some(expected) = &expected_digest {
                assert_eq!(&sample.digest, expected, "paired query oracle mismatch");
            } else {
                expected_digest = Some(sample.digest.clone());
            }
            arms[arm.index()].push(sample);
        }
    }
    CaseResult { case, arms }
}

fn execute(
    config: &BenchConfig,
    fixture: &Fixture,
    case: WorkloadCase,
    request: &QueryRequest,
    arm: ExecutionArm,
) -> Sample {
    let before_process = process_io_counters();
    let before_device = BlockStatSnapshot::capture(&config.devices).unwrap();
    let before_cpu = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let response = match arm {
        ExecutionArm::AuthorityBaseline => authority_baseline(&fixture.db, case.tenant(), request),
        ExecutionArm::StorageTyped => {
            let response = fixture.db.query(case.tenant(), request).unwrap();
            MeasuredResponse {
                rows: response.rows,
                snapshot_seq: response.snapshot_seq,
                actual_access_operator: response.plan.actual_access_operator,
                scanned_rows: response.plan.scanned_rows.unwrap(),
                filtered_rows: response.plan.filtered_rows.unwrap(),
                storage_typed_scan: response.plan.storage_typed_scan,
                degraded: response.plan.degraded,
            }
        }
    };
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap()).unwrap();
    let process_delta = process_delta(before_process, process_io_counters());
    let device_delta = BlockStatSnapshot::capture(&config.devices)
        .unwrap()
        .checked_delta(&before_device)
        .unwrap();
    let block_read_sectors =
        (!config.devices.devices.is_empty()).then(|| device_delta.sectors_read().unwrap());
    let digest_value = Digest::blake3(&serde_json::to_vec(&response.rows).unwrap());
    let digest = format!("{}:{}", digest_value.algorithm, digest_value.value);
    assert_eq!(response.snapshot_seq, fixture.snapshot(case));
    assert_eq!(
        response.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );
    match arm {
        ExecutionArm::StorageTyped => {
            assert!(!response.degraded);
            let trace = response.storage_typed_scan.as_ref().unwrap();
            assert!(
                trace.physical_candidates
                    <= trace
                        .typed_rows_matched
                        .saturating_add(trace.fallback_candidates),
                "typed work receipt cannot undercount accepted physical candidates"
            );
            assert!(trace.pages > 0);
            assert_eq!(trace.continuation_pages.saturating_add(1), trace.pages);
            assert!(trace.candidate_window_capacity <= 257);
            if !case.historical() && config.records.div_ceil(config.tenants) > 256 {
                assert!(
                    trace.pages >= 2,
                    "large current tenant did not cross a page"
                );
                assert!(trace.continuation_pages > 0);
                assert!(trace.candidate_lookahead > 0);
            }
            assert!(
                trace.schema_pruned_file_rows + trace.schema_pruned_delta_rows > 0,
                "schema-identity workload did not prune any unrelated row"
            );
            assert!(
                trace.schema_summary_pruned_file_groups > 0
                    && trace.schema_summary_pruned_file_rows > 0,
                "verified group summary did not remove any authority read"
            );
            assert!(
                trace.schema_summary_pruned_file_rows <= trace.schema_pruned_file_rows,
                "summary-pruned rows are not a subset of file schema pruning"
            );
        }
        ExecutionArm::AuthorityBaseline => {
            assert!(response.storage_typed_scan.is_none());
        }
    }
    Sample {
        wall_ns,
        cpu,
        block_read_sectors,
        digest: digest.clone(),
        report: json!({
            "arm":arm.name(),
            "wall_ns":wall_ns,
            "thread_schedstat":cpu,
            "snapshot":response.snapshot_seq,
            "rows":response.rows.len(),
            "result_digest":digest,
            "scanned_rows":response.scanned_rows,
            "filtered_rows":response.filtered_rows,
            "storage_typed_scan":response.storage_typed_scan,
            "process_io_delta":process_delta,
            "block_device_delta":device_delta.stats,
            "block_device_read_bytes":block_read_sectors.and_then(|sectors| sectors.checked_mul(KERNEL_SECTOR_BYTES)),
            "rss_high_water_bytes":rss_high_water_bytes(),
        }),
    }
}

fn authority_baseline(db: &Database, tenant: &str, request: &QueryRequest) -> MeasuredResponse {
    let state = db.state.read().unwrap();
    let (query, logical_plan) = cognivium_query::compile(
        &request.cypher,
        &request.parameters,
        state.commit_seq,
        request.valid_time.unwrap(),
        request.max_rows,
    )
    .unwrap();
    let claim_index = db.claim_index.read().unwrap();
    let resource_index = db.resource_index.read().unwrap();
    let index_watermark = claim_index
        .watermark()
        .delta_seq
        .0
        .min(resource_index.watermark().delta_seq.0);
    let statistics = EngineQueryStatistics::new(
        &state,
        tenant,
        index_watermark,
        QueryAccessCapabilities::from_indexes(claim_index.as_ref(), resource_index.as_ref()),
    )
    .statistics(&query)
    .unwrap();
    let physical_plan = BuiltinCostPlanner
        .plan(&query, &logical_plan, &statistics)
        .unwrap();
    assert!(physical_plan.access_paths.is_empty());
    let started = Instant::now();
    let execution = execute_bound_query(
        &state,
        tenant,
        &query,
        &physical_plan,
        QueryExecutionContext {
            started,
            deadline: Duration::from_millis(request.deadline_ms),
            limits: QueryExecutionLimits {
                max_scan_rows: request.max_scan_rows,
                max_join_build_rows: request.max_join_build_rows,
                max_path_frontier: request.max_path_frontier,
                max_expanded_edges: request.max_expanded_edges,
                max_sort_rows: request.max_sort_rows,
            },
            claim_index: claim_index.as_ref(),
            resource_index: resource_index.as_ref(),
            result_memory: &db.query_result_memory,
        },
    )
    .unwrap();
    let actual_rows = execution.rows.len();
    MeasuredResponse {
        rows: execution.rows,
        snapshot_seq: query.snapshot,
        actual_access_operator: execution.actual_access_operator,
        scanned_rows: execution.scanned_rows,
        filtered_rows: execution.scanned_rows.saturating_sub(actual_rows),
        storage_typed_scan: None,
        degraded: execution.degraded,
    }
}

fn process_delta(before: Option<ProcessIoCounters>, after: Option<ProcessIoCounters>) -> Value {
    before
        .zip(after)
        .and_then(|(before, after)| {
            Some(json!({
                "read_bytes":after.storage_bytes[0].checked_sub(before.storage_bytes[0])?,
                "write_bytes":after.storage_bytes[1].checked_sub(before.storage_bytes[1])?,
                "read_calls":after.read_write_calls[0].checked_sub(before.read_write_calls[0])?,
                "write_calls":after.read_write_calls[1].checked_sub(before.read_write_calls[1])?,
            }))
        })
        .unwrap_or(Value::Null)
}

fn rss_high_water_bytes() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_arm_order_and_identity_are_stable() {
        assert_eq!(ExecutionArm::ALL[0], ExecutionArm::AuthorityBaseline);
        assert_eq!(ExecutionArm::StorageTyped.index(), 1);
        assert_eq!(ExecutionArm::AuthorityBaseline.name(), "authority_baseline");
    }

    #[test]
    fn unavailable_or_regressing_process_counters_are_not_zero() {
        assert_eq!(process_delta(None, None), Value::Null);
        let before = ProcessIoCounters {
            storage_bytes: [10, 20],
            read_write_calls: [3, 4],
        };
        let after = ProcessIoCounters {
            storage_bytes: [9, 21],
            read_write_calls: [5, 6],
        };
        assert_eq!(process_delta(Some(before), Some(after)), Value::Null);
    }
}
