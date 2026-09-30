use cognivium_common::Result;

use crate::error::{corrupt, limit};
use crate::latency::{
    LatencyDistribution, OperationLatencyAccumulator, OperationLatencyDistributions,
};
use crate::report_schema::{
    DistributionEvidence, FailureEvidence, Hex32, OperationEvidence, OperationLatencyEvidence,
    ResourceEvidence,
};
use crate::{AttemptDiagnostic, CoverageMinimums, OperationCounts, ResourceObservation, SoakEvent};

const SIGNIFICAND_BUCKETS: usize = 32;
const HISTOGRAM_BUCKETS: usize = 64 * SIGNIFICAND_BUCKETS;
const MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM: u32 = 31_250;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthorityReportFacts {
    pub started_unix_ms: u64,
    pub finished_unix_ms: u64,
    pub window_active: DistributionEvidence,
    pub operation_latency: OperationLatencyEvidence,
    pub resources: ResourceEvidence,
    pub failures: FailureEvidence,
    pub result_distribution_chain_digest: [u8; 32],
    pub degradation_mask: u64,
    pub final_window_full_verify: bool,
}

pub(crate) struct AuthorityReportAccumulator {
    first_started_unix_ms: Option<u64>,
    last_finished_unix_ms: Option<u64>,
    active_histogram: IntegerHistogram,
    operation_latency: OperationLatencyAccumulator,
    resources: ResourceAccumulator,
    failures: FailureAccumulator,
    result_chain: blake3::Hasher,
    degradation_mask: u64,
    final_window_full_verify: bool,
}

impl AuthorityReportAccumulator {
    pub(crate) fn new() -> Self {
        let mut result_chain = blake3::Hasher::new();
        result_chain.update(b"cognivium-soak-result-distribution-chain-v1");
        Self {
            first_started_unix_ms: None,
            last_finished_unix_ms: None,
            active_histogram: IntegerHistogram::new(),
            operation_latency: OperationLatencyAccumulator::default(),
            resources: ResourceAccumulator::default(),
            failures: FailureAccumulator::new(),
            result_chain,
            degradation_mask: 0,
            final_window_full_verify: false,
        }
    }

    pub(crate) fn push_event(&mut self, event: &SoakEvent) -> Result<()> {
        if self.first_started_unix_ms.is_none() {
            self.first_started_unix_ms = Some(event.started_unix_ms);
        }
        self.last_finished_unix_ms = Some(event.finished_unix_ms);
        self.active_histogram.push(event.active_ns)?;
        self.operation_latency.merge(&event.operation_latency)?;
        self.resources.push(event.resources)?;
        self.result_chain.update(&event.sequence.to_le_bytes());
        self.result_chain.update(&event.result_distribution_digest);
        self.degradation_mask |= event.degradation_mask;
        self.final_window_full_verify = event.operations.verify != 0;
        Ok(())
    }

    pub(crate) fn push_diagnostic(&mut self, diagnostic: &AttemptDiagnostic) -> Result<()> {
        self.failures.push(diagnostic)
    }

    pub(crate) fn finish(self) -> Result<AuthorityReportFacts> {
        Ok(AuthorityReportFacts {
            started_unix_ms: self
                .first_started_unix_ms
                .ok_or_else(|| corrupt("soak report has no first event"))?,
            finished_unix_ms: self
                .last_finished_unix_ms
                .ok_or_else(|| corrupt("soak report has no final event"))?,
            window_active: self.active_histogram.finish()?,
            operation_latency: operation_latency_evidence(self.operation_latency.finish()?),
            resources: self.resources.finish()?,
            failures: self.failures.finish(),
            result_distribution_chain_digest: *self.result_chain.finalize().as_bytes(),
            degradation_mask: self.degradation_mask,
            final_window_full_verify: self.final_window_full_verify,
        })
    }
}

fn operation_latency_evidence(value: OperationLatencyDistributions) -> OperationLatencyEvidence {
    OperationLatencyEvidence {
        algorithm: crate::LATENCY_ALGORITHM.to_owned(),
        maximum_relative_bucket_width_ppm: crate::LATENCY_MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM,
        query: value.query.map(distribution_evidence),
        write: value.write.map(distribution_evidence),
        maintenance: value.maintenance.map(distribution_evidence),
    }
}

fn distribution_evidence(value: LatencyDistribution) -> DistributionEvidence {
    DistributionEvidence {
        algorithm: crate::LATENCY_ALGORITHM.to_owned(),
        maximum_relative_bucket_width_ppm: crate::LATENCY_MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM,
        count: value.count,
        minimum_ns: value.minimum_ns,
        maximum_ns: value.maximum_ns,
        sum_ns: value.sum_ns,
        p50_upper_ns: value.p50_upper_ns,
        p95_upper_ns: value.p95_upper_ns,
        p99_upper_ns: value.p99_upper_ns,
    }
}

#[derive(Default)]
struct ResourceAccumulator {
    first: Option<ResourceObservation>,
    final_value: Option<ResourceObservation>,
    peak: ResourceObservation,
    logical_read: u64,
    logical_write: u64,
    backend_read: u64,
    backend_write: u64,
    physical_read: u64,
    physical_write: u64,
}

impl ResourceAccumulator {
    fn push(&mut self, value: ResourceObservation) -> Result<()> {
        if self.first.is_none() {
            self.first = Some(value);
        }
        self.final_value = Some(value);
        self.peak.peak_rss_bytes = self.peak.peak_rss_bytes.max(value.peak_rss_bytes);
        self.peak.database_bytes = self.peak.database_bytes.max(value.database_bytes);
        self.peak.control_bytes = self.peak.control_bytes.max(value.control_bytes);
        self.peak.wal_bytes = self.peak.wal_bytes.max(value.wal_bytes);
        self.peak.artifact_bytes = self.peak.artifact_bytes.max(value.artifact_bytes);
        self.peak.maintenance_debt_bytes = self
            .peak
            .maintenance_debt_bytes
            .max(value.maintenance_debt_bytes);
        checked_add(&mut self.logical_read, value.logical_read_bytes)?;
        checked_add(&mut self.logical_write, value.logical_write_bytes)?;
        checked_add(&mut self.backend_read, value.backend_read_bytes)?;
        checked_add(&mut self.backend_write, value.backend_write_bytes)?;
        checked_add(&mut self.physical_read, value.physical_read_bytes)?;
        checked_add(&mut self.physical_write, value.physical_write_bytes)?;
        Ok(())
    }

    fn finish(self) -> Result<ResourceEvidence> {
        let first = self
            .first
            .ok_or_else(|| corrupt("soak report has no first resource observation"))?;
        let final_value = self
            .final_value
            .ok_or_else(|| corrupt("soak report has no final resource observation"))?;
        Ok(ResourceEvidence {
            peak_rss_bytes: self.peak.peak_rss_bytes,
            database_first_bytes: first.database_bytes,
            database_final_bytes: final_value.database_bytes,
            database_peak_bytes: self.peak.database_bytes,
            control_first_bytes: first.control_bytes,
            control_final_bytes: final_value.control_bytes,
            control_peak_bytes: self.peak.control_bytes,
            wal_first_bytes: first.wal_bytes,
            wal_final_bytes: final_value.wal_bytes,
            wal_peak_bytes: self.peak.wal_bytes,
            artifact_first_bytes: first.artifact_bytes,
            artifact_final_bytes: final_value.artifact_bytes,
            artifact_peak_bytes: self.peak.artifact_bytes,
            maintenance_debt_first_bytes: first.maintenance_debt_bytes,
            maintenance_debt_final_bytes: final_value.maintenance_debt_bytes,
            maintenance_debt_peak_bytes: self.peak.maintenance_debt_bytes,
            logical_read_bytes: self.logical_read,
            logical_write_bytes: self.logical_write,
            backend_read_bytes: self.backend_read,
            backend_write_bytes: self.backend_write,
            physical_read_bytes: self.physical_read,
            physical_write_bytes: self.physical_write,
        })
    }
}

struct FailureAccumulator {
    count: u64,
    stages: [u64; 9],
    timeouts: u64,
    exits: u64,
    signals: u64,
    stderr_truncated: u64,
    chain: blake3::Hasher,
}

impl FailureAccumulator {
    fn new() -> Self {
        let mut chain = blake3::Hasher::new();
        chain.update(b"cognivium-soak-diagnostic-error-chain-v1");
        Self {
            count: 0,
            stages: [0; 9],
            timeouts: 0,
            exits: 0,
            signals: 0,
            stderr_truncated: 0,
            chain,
        }
    }

    fn push(&mut self, value: &AttemptDiagnostic) -> Result<()> {
        checked_add(&mut self.count, 1)?;
        let index = usize::from(value.stage as u16 - 1);
        checked_add(&mut self.stages[index], 1)?;
        checked_add(&mut self.timeouts, u64::from(value.timed_out))?;
        checked_add(&mut self.exits, u64::from(value.exit_code.is_some()))?;
        checked_add(
            &mut self.signals,
            u64::from(value.terminating_signal.is_some()),
        )?;
        checked_add(
            &mut self.stderr_truncated,
            u64::from(value.stderr_truncated),
        )?;
        self.chain.update(&value.sequence.to_le_bytes());
        self.chain.update(&value.attempt.to_le_bytes());
        self.chain.update(&(value.stage as u16).to_le_bytes());
        self.chain
            .update(&(value.error_code.len() as u16).to_le_bytes());
        self.chain.update(value.error_code.as_bytes());
        Ok(())
    }

    fn finish(self) -> FailureEvidence {
        FailureEvidence {
            diagnostic_count: self.count,
            request_publication: self.stages[0],
            worker_spawn: self.stages[1],
            worker_wait: self.stages[2],
            worker_timeout: self.stages[3],
            worker_exit: self.stages[4],
            receipt_read: self.stages[5],
            receipt_decode: self.stages[6],
            receipt_validation: self.stages[7],
            event_publication: self.stages[8],
            timeout_count: self.timeouts,
            exit_count: self.exits,
            signal_count: self.signals,
            stderr_truncated_count: self.stderr_truncated,
            error_chain_digest: Hex32::new(*self.chain.finalize().as_bytes()),
        }
    }
}

struct IntegerHistogram {
    counts: Box<[u64; HISTOGRAM_BUCKETS]>,
    observed_maxima: Box<[u64; HISTOGRAM_BUCKETS]>,
    count: u64,
    sum: u64,
    minimum: u64,
    maximum: u64,
}

impl IntegerHistogram {
    fn new() -> Self {
        Self {
            counts: Box::new([0; HISTOGRAM_BUCKETS]),
            observed_maxima: Box::new([0; HISTOGRAM_BUCKETS]),
            count: 0,
            sum: 0,
            minimum: u64::MAX,
            maximum: 0,
        }
    }

    fn push(&mut self, value: u64) -> Result<()> {
        if value == 0 {
            return Err(corrupt("soak report duration sample is zero"));
        }
        let index = bucket_index(value);
        checked_add(&mut self.counts[index], 1)?;
        self.observed_maxima[index] = self.observed_maxima[index].max(value);
        checked_add(&mut self.count, 1)?;
        checked_add(&mut self.sum, value)?;
        self.minimum = self.minimum.min(value);
        self.maximum = self.maximum.max(value);
        Ok(())
    }

    fn finish(self) -> Result<DistributionEvidence> {
        if self.count == 0 {
            return Err(corrupt("soak report duration histogram is empty"));
        }
        Ok(DistributionEvidence {
            algorithm: "binary_significand_5_v1".to_owned(),
            maximum_relative_bucket_width_ppm: MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM,
            count: self.count,
            minimum_ns: self.minimum,
            maximum_ns: self.maximum,
            sum_ns: self.sum,
            p50_upper_ns: self.percentile_upper(50)?,
            p95_upper_ns: self.percentile_upper(95)?,
            p99_upper_ns: self.percentile_upper(99)?,
        })
    }

    fn percentile_upper(&self, percentile: u64) -> Result<u64> {
        let target = u64::try_from((u128::from(self.count) * u128::from(percentile)).div_ceil(100))
            .map_err(|_| limit("soak report percentile rank overflows"))?;
        let mut seen = 0_u64;
        for (count, maximum) in self.counts.iter().zip(self.observed_maxima.iter()) {
            checked_add(&mut seen, *count)?;
            if seen >= target {
                return Ok(*maximum);
            }
        }
        Err(corrupt("soak report histogram count is inconsistent"))
    }
}

fn bucket_index(value: u64) -> usize {
    let exponent = 63_u32 - value.leading_zeros();
    let normalized = if exponent >= 5 {
        value >> (exponent - 5)
    } else {
        value << (5 - exponent)
    };
    let sub = usize::try_from(normalized - 32).expect("normalized five-bit significand");
    usize::try_from(exponent).expect("u64 exponent") * SIGNIFICAND_BUCKETS + sub
}

fn checked_add(total: &mut u64, value: u64) -> Result<()> {
    *total = total
        .checked_add(value)
        .ok_or_else(|| limit("soak report aggregate counter overflows"))?;
    Ok(())
}

impl OperationEvidence {
    pub(crate) fn from_counts(value: OperationCounts) -> Self {
        Self {
            ingest: value.ingest,
            query: value.query,
            historical_query: value.historical_query,
            graph_query: value.graph_query,
            memory_operation: value.memory_operation,
            checkpoint: value.checkpoint,
            verify: value.verify,
            backup: value.backup,
            restore: value.restore,
            index_operation: value.index_operation,
            process_restart: value.process_restart,
            fault_recovery: value.fault_recovery,
        }
    }

    pub(crate) fn from_minimums(value: CoverageMinimums) -> Self {
        Self {
            ingest: value.ingest,
            query: value.query,
            historical_query: value.historical_query,
            graph_query: value.graph_query,
            memory_operation: value.memory_operation,
            checkpoint: value.checkpoint,
            verify: value.verify,
            backup: value.backup,
            restore: value.restore,
            index_operation: value.index_operation,
            process_restart: value.process_restart,
            fault_recovery: value.fault_recovery,
        }
    }
}
