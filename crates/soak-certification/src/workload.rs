use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::Result;

use crate::error::{conflict, invalid, limit};
use crate::{OperationCounts, SoakPlan};

pub const MAX_WORKLOAD_PROVIDERS: usize = 256;
pub const MAX_WORKLOAD_ID_BYTES: usize = 64;
pub const KNOWN_DEGRADATION_MASK: u64 = 0;

pub trait WorkloadProvider: Debug + Send + Sync {
    fn key(&self) -> &WorkloadKey;
    fn validate_configuration(&self, plan: &WorkloadPlan) -> Result<()>;
}

#[derive(Debug, Default)]
pub struct WorkloadRegistry {
    providers: BTreeMap<WorkloadKey, Arc<dyn WorkloadProvider>>,
}

impl WorkloadRegistry {
    pub fn register(&mut self, provider: Arc<dyn WorkloadProvider>) -> Result<()> {
        provider.key().validate()?;
        if self.providers.len() >= MAX_WORKLOAD_PROVIDERS {
            return Err(limit("soak workload provider registry is full"));
        }
        if self.providers.contains_key(provider.key()) {
            return Err(conflict("soak workload provider is already registered"));
        }
        self.providers.insert(provider.key().clone(), provider);
        Ok(())
    }

    pub fn provider(&self, plan: &WorkloadPlan) -> Result<Arc<dyn WorkloadProvider>> {
        let provider = self
            .providers
            .get(&plan.key)
            .cloned()
            .ok_or_else(|| invalid("soak workload provider is not registered"))?;
        provider.validate_configuration(plan)?;
        Ok(provider)
    }

    pub fn len(&self) -> usize {
        self.providers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkloadKey {
    pub id: String,
    pub major: u16,
    pub minor: u16,
}

impl WorkloadKey {
    pub fn validate(&self) -> Result<()> {
        if self.id.is_empty()
            || self.id.len() > MAX_WORKLOAD_ID_BYTES
            || self.major == 0
            || !self.id.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'-' | b'_')
            })
        {
            return Err(invalid("soak workload provider key is not canonical"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadPlan {
    pub key: WorkloadKey,
    pub tenant_count: u16,
    pub embedding_dimensions: u16,
    pub max_backup_generations: u16,
    pub ingests_per_window: u32,
    pub current_queries_per_window: u32,
    pub historical_queries_per_window: u32,
    pub retrieval_queries_per_window: u32,
    pub memory_operations_per_window: u32,
    pub graph_queries_per_window: u32,
    pub verify_every_windows: u32,
    pub checkpoint_every_windows: u32,
    pub backup_every_windows: u32,
    pub restore_every_windows: u32,
    pub index_every_windows: u32,
    pub memory_maintenance_every_windows: u32,
    pub graph_maintenance_every_windows: u32,
    pub fault_every_windows: u32,
    pub max_results_per_operation: u32,
    pub max_text_bytes: u32,
    pub max_query_scan_rows: u64,
    pub max_query_join_rows: u64,
    pub max_window_operations: u64,
    pub window_deadline_ms: u64,
    pub allowed_degradation_mask: u64,
}

impl WorkloadPlan {
    pub fn validate(&self) -> Result<()> {
        self.key.validate()?;
        if !(1..=64).contains(&self.tenant_count)
            || !(1..=4_096).contains(&self.embedding_dimensions)
            || !(1..=10_000).contains(&self.max_results_per_operation)
            || !(1..=1_048_576).contains(&self.max_text_bytes)
            || !(1..=100_000_000).contains(&self.max_query_scan_rows)
            || !(1..=10_000_000).contains(&self.max_query_join_rows)
            || !(100..=86_400_000).contains(&self.window_deadline_ms)
        {
            return Err(invalid(
                "soak workload scalar limit is outside its supported range",
            ));
        }
        if self.allowed_degradation_mask & !KNOWN_DEGRADATION_MASK != 0 {
            return Err(invalid("soak workload allows an unknown degradation"));
        }
        let counts = self.operation_counts();
        if counts.iter().all(|value| *value == 0) {
            return Err(invalid("soak workload has no per-window operation"));
        }
        if counts.iter().any(|value| *value > 1_000_000) {
            return Err(limit(
                "soak workload per-kind operation count exceeds 1,000,000",
            ));
        }
        let worst_periodic = self
            .periods()
            .into_iter()
            .filter(|period| *period != 0)
            .count() as u64;
        let required = counts.into_iter().try_fold(worst_periodic, |total, value| {
            total.checked_add(u64::from(value))
        });
        let required = required.ok_or_else(|| limit("soak workload operation count overflows"))?;
        if self.max_window_operations < required || self.max_window_operations > 10_000_000 {
            return Err(limit(
                "soak workload maximum operations does not cover its worst window",
            ));
        }
        let backup_enabled = self.backup_every_windows != 0;
        if backup_enabled != (self.max_backup_generations != 0) {
            return Err(invalid(
                "soak backup cadence and retained generation count must be enabled together",
            ));
        }
        if self.max_backup_generations > 1_024 {
            return Err(limit("soak retained backup generation count exceeds 1,024"));
        }
        if self.restore_every_windows != 0
            && (!backup_enabled
                || self.restore_every_windows < self.backup_every_windows
                || !self
                    .restore_every_windows
                    .is_multiple_of(self.backup_every_windows))
        {
            return Err(invalid(
                "soak restore cadence must be a multiple of an enabled backup cadence",
            ));
        }
        Ok(())
    }

    pub fn validate_for_plan(&self, plan: &SoakPlan) -> Result<()> {
        self.validate()?;
        plan.validate()?;
        if self.digest()? != plan.workload_digest {
            return Err(invalid("soak workload digest does not match the plan"));
        }
        let maximum_window_ns = self
            .window_deadline_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| limit("soak workload window duration overflows"))?;
        let maximum_run_ns = maximum_window_ns
            .checked_mul(plan.limits.max_events)
            .ok_or_else(|| limit("soak workload run duration overflows"))?;
        if plan.window_target_ns > maximum_window_ns
            || maximum_run_ns < plan.tier.required_active_ns()
        {
            return Err(invalid(
                "soak workload deadlines cannot satisfy the plan duration",
            ));
        }
        let maximum = self.maximum_coverage(plan.limits.max_events)?;
        if maximum
            .into_iter()
            .zip(plan.coverage.as_array())
            .any(|(actual, required)| actual < required)
        {
            return Err(invalid(
                "soak workload cannot meet the plan coverage minima within max_events",
            ));
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        self.validate()?;
        Ok(*blake3::hash(&self.encode()?).as_bytes())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        crate::workload_wire::encode(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        crate::workload_wire::decode(bytes)
    }

    pub const fn operation_counts(&self) -> [u32; 6] {
        [
            self.ingests_per_window,
            self.current_queries_per_window,
            self.historical_queries_per_window,
            self.retrieval_queries_per_window,
            self.memory_operations_per_window,
            self.graph_queries_per_window,
        ]
    }

    pub const fn periods(&self) -> [u32; 8] {
        [
            self.verify_every_windows,
            self.checkpoint_every_windows,
            self.backup_every_windows,
            self.restore_every_windows,
            self.index_every_windows,
            self.memory_maintenance_every_windows,
            self.graph_maintenance_every_windows,
            self.fault_every_windows,
        ]
    }

    pub fn expected_operation_counts(&self, sequence: u64) -> Result<OperationCounts> {
        self.validate()?;
        let query = self
            .current_queries_per_window
            .checked_add(self.retrieval_queries_per_window)
            .ok_or_else(|| limit("soak expected query count overflows"))?;
        let memory_operation = self
            .memory_operations_per_window
            .checked_add(u32::from(due(
                sequence,
                self.memory_maintenance_every_windows,
            )?))
            .ok_or_else(|| limit("soak expected memory operation count overflows"))?;
        let graph_query = self
            .graph_queries_per_window
            .checked_add(u32::from(due(
                sequence,
                self.graph_maintenance_every_windows,
            )?))
            .ok_or_else(|| limit("soak expected graph operation count overflows"))?;
        Ok(OperationCounts {
            ingest: u64::from(self.ingests_per_window),
            query: u64::from(query),
            historical_query: u64::from(self.historical_queries_per_window),
            graph_query: u64::from(graph_query),
            memory_operation: u64::from(memory_operation),
            checkpoint: u64::from(due(sequence, self.checkpoint_every_windows)?),
            verify: u64::from(due(sequence, self.verify_every_windows)?),
            backup: u64::from(due(sequence, self.backup_every_windows)?),
            restore: u64::from(due(sequence, self.restore_every_windows)?),
            index_operation: u64::from(due(sequence, self.index_every_windows)?),
            process_restart: 1,
            fault_recovery: u64::from(due(sequence, self.fault_every_windows)?),
        })
    }

    fn maximum_coverage(&self, windows: u64) -> Result<[u64; 12]> {
        let multiply = |value: u32| {
            windows
                .checked_mul(u64::from(value))
                .ok_or_else(|| limit("soak workload coverage count overflows"))
        };
        Ok([
            multiply(self.ingests_per_window)?,
            multiply(
                self.current_queries_per_window
                    .checked_add(self.retrieval_queries_per_window)
                    .ok_or_else(|| limit("soak query coverage count overflows"))?,
            )?,
            multiply(self.historical_queries_per_window)?,
            multiply(self.graph_queries_per_window)?
                .checked_add(periodic_occurrences(
                    windows,
                    self.graph_maintenance_every_windows,
                ))
                .ok_or_else(|| limit("soak graph coverage count overflows"))?,
            multiply(self.memory_operations_per_window)?
                .checked_add(periodic_occurrences(
                    windows,
                    self.memory_maintenance_every_windows,
                ))
                .ok_or_else(|| limit("soak memory coverage count overflows"))?,
            periodic_occurrences(windows, self.checkpoint_every_windows),
            periodic_occurrences(windows, self.verify_every_windows),
            periodic_occurrences(windows, self.backup_every_windows),
            periodic_occurrences(windows, self.restore_every_windows),
            periodic_occurrences(windows, self.index_every_windows),
            windows,
            periodic_occurrences(windows, self.fault_every_windows),
        ])
    }
}

fn due(sequence: u64, period: u32) -> Result<bool> {
    if period == 0 {
        return Ok(false);
    }
    sequence
        .checked_add(1)
        .map(|ordinal| ordinal.is_multiple_of(u64::from(period)))
        .ok_or_else(|| limit("soak workload sequence overflows"))
}

const fn periodic_occurrences(windows: u64, period: u32) -> u64 {
    if period == 0 {
        0
    } else {
        windows / period as u64
    }
}
