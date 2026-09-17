use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use cognivium_common::{Digest, SharedMemoryBudget, StableError};
use cognivium_integrity_tree::{IntegrityTreeRegistry, TreeLimits, TreePageCacheConfig};
use cognivium_replication_local::{
    GenerationIntegrityRuntime, GenerationScrubBatchReceipt, GenerationScrubConfig,
    GenerationScrubSession, InstalledGeneration, LocalGenerationReader, LocalReplicationConfig,
};
use cognivium_resource_governor::{ResourceGovernor, ResourceGovernorConfig};

use super::super::*;
use super::generation::ReplicationGenerationConfig;

const MINIMUM_BATCH_DEADLINE_MILLIS: u64 = 100;
const MAXIMUM_BATCH_DEADLINE_MILLIS: u64 = 24 * 60 * 60 * 1_000;
const MINIMUM_SCHEDULE_MILLIS: u64 = 1_000;
const MAXIMUM_SCHEDULE_MILLIS: u64 = 7 * 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationScrubConfig {
    pub enabled: bool,
    pub control_memory_hard_bytes: usize,
    pub maximum_tree_memory_bytes: usize,
    pub maximum_payload_bytes_per_batch: u64,
    pub maximum_leaves_per_batch: u64,
    pub maximum_files_per_batch: u64,
    pub maximum_sidecar_bytes_per_open: u64,
    pub sidecar_page_bytes: usize,
    pub sidecar_cache_slots: usize,
    pub batch_deadline_millis: u64,
    pub interval_millis: u64,
    pub failure_backoff_millis: u64,
}

impl Default for ReplicationScrubConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            control_memory_hard_bytes: 1024 * 1024,
            maximum_tree_memory_bytes: 128 * 1024 * 1024,
            maximum_payload_bytes_per_batch: 64 * 1024 * 1024,
            maximum_leaves_per_batch: 1_024,
            maximum_files_per_batch: 1,
            maximum_sidecar_bytes_per_open: 64 * 1024 * 1024,
            sidecar_page_bytes: 64 * 1024,
            sidecar_cache_slots: 2,
            batch_deadline_millis: 30_000,
            interval_millis: 60_000,
            failure_backoff_millis: 5 * 60_000,
        }
    }
}

impl ReplicationScrubConfig {
    pub fn validate(
        self,
        resources: &ResourceGovernorConfig,
        local: LocalReplicationConfig,
    ) -> cognivium_common::Result<Self> {
        let required_control = local.control_state_memory_upper_bound()?;
        let page_cache = TreePageCacheConfig {
            page_bytes: self.sidecar_page_bytes,
            slots: self.sidecar_cache_slots,
        };
        if self.maximum_payload_bytes_per_batch == 0
            || self.maximum_leaves_per_batch == 0
            || self.maximum_files_per_batch != 1
            || self.maximum_sidecar_bytes_per_open < 1_024
            || page_cache.validate().is_err()
            || !(MINIMUM_BATCH_DEADLINE_MILLIS..=MAXIMUM_BATCH_DEADLINE_MILLIS)
                .contains(&self.batch_deadline_millis)
            || !(MINIMUM_SCHEDULE_MILLIS..=MAXIMUM_SCHEDULE_MILLIS).contains(&self.interval_millis)
            || !(MINIMUM_SCHEDULE_MILLIS..=MAXIMUM_SCHEDULE_MILLIS)
                .contains(&self.failure_backoff_millis)
        {
            return Err(StableError::new(
                "REPLICA_SCRUB_CONFIG",
                "replica scrub memory, work or scheduling limits are invalid",
            ));
        }
        if self.enabled {
            resources.validate_child_memory_limit(self.control_memory_hard_bytes)?;
            resources.validate_child_memory_limit(self.maximum_tree_memory_bytes)?;
            if self.control_memory_hard_bytes < required_control {
                return Err(StableError::new(
                    "REPLICA_SCRUB_CONFIG",
                    "replica scrub control memory cannot hold one atomic cursor state",
                ));
            }
        }
        Ok(self)
    }

    pub const fn batch_deadline(self) -> Duration {
        Duration::from_millis(self.batch_deadline_millis)
    }

    pub const fn interval(self) -> Duration {
        Duration::from_millis(self.interval_millis)
    }

    pub const fn failure_backoff(self) -> Duration {
        Duration::from_millis(self.failure_backoff_millis)
    }

    fn local(self) -> GenerationScrubConfig {
        GenerationScrubConfig {
            maximum_payload_bytes_per_batch: self.maximum_payload_bytes_per_batch,
            maximum_leaves_per_batch: self.maximum_leaves_per_batch,
            maximum_files_per_batch: self.maximum_files_per_batch,
            maximum_sidecar_bytes_per_open: self.maximum_sidecar_bytes_per_open,
            page_cache: TreePageCacheConfig {
                page_bytes: self.sidecar_page_bytes,
                slots: self.sidecar_cache_slots,
            },
        }
    }
}

pub type ManagedReplicaScrubReceipt = GenerationScrubBatchReceipt;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ManagedReplicaScrubStatus {
    pub enabled: bool,
    pub healthy: bool,
    pub active_generation_digest: Option<Digest>,
    pub consecutive_failures: u64,
    pub last_success_millis: Option<u64>,
    pub last_failure_millis: Option<u64>,
    pub last_error_code: Option<String>,
    pub last_receipt: Option<ManagedReplicaScrubReceipt>,
}

impl ManagedReplicaScrubStatus {
    fn disabled() -> Self {
        Self {
            enabled: false,
            healthy: true,
            active_generation_digest: None,
            consecutive_failures: 0,
            last_success_millis: None,
            last_failure_millis: None,
            last_error_code: None,
            last_receipt: None,
        }
    }

    fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::disabled()
        }
    }
}

#[derive(Debug)]
pub(super) struct ManagedReplicaScrubber {
    config: ReplicationScrubConfig,
    enabled: Option<EnabledScrubber>,
}

#[derive(Debug)]
struct EnabledScrubber {
    control_memory: SharedMemoryBudget,
    integrity_runtime: GenerationIntegrityRuntime,
    state: Mutex<ScrubState>,
}

#[derive(Debug)]
struct ScrubState {
    bound: Option<BoundSession>,
    status: ManagedReplicaScrubStatus,
}

#[derive(Debug)]
struct BoundSession {
    generation_digest: Digest,
    session: GenerationScrubSession,
}

impl ManagedReplicaScrubber {
    pub(super) fn new(
        config: ReplicationScrubConfig,
        local: LocalReplicationConfig,
        generation: &ReplicationGenerationConfig,
        resources: &ResourceGovernor,
        registry: Arc<IntegrityTreeRegistry>,
    ) -> Result<Self> {
        let config = config
            .validate(resources.config(), local)
            .map_err(resource_error)?;
        let enabled = if config.enabled {
            let control_memory = resources
                .memory_pool(config.control_memory_hard_bytes)
                .map_err(resource_error)?;
            let tree_memory = resources
                .memory_pool(config.maximum_tree_memory_bytes)
                .map_err(resource_error)?;
            let mut limits: TreeLimits = generation.tree_limits;
            limits.maximum_resident_bytes = limits
                .maximum_resident_bytes
                .min(config.maximum_tree_memory_bytes);
            limits.maximum_sidecar_bytes = limits
                .maximum_sidecar_bytes
                .min(config.maximum_sidecar_bytes_per_open);
            let integrity_runtime = GenerationIntegrityRuntime::new(registry, tree_memory, limits)
                .map_err(replication_error)?;
            Some(EnabledScrubber {
                control_memory,
                integrity_runtime,
                state: Mutex::new(ScrubState {
                    bound: None,
                    status: ManagedReplicaScrubStatus::enabled(),
                }),
            })
        } else {
            None
        };
        Ok(Self { config, enabled })
    }

    pub(super) const fn config(&self) -> ReplicationScrubConfig {
        self.config
    }

    pub(super) fn status(&self) -> Result<ManagedReplicaScrubStatus> {
        let Some(enabled) = &self.enabled else {
            return Ok(ManagedReplicaScrubStatus::disabled());
        };
        enabled
            .state
            .lock()
            .map(|state| state.status.clone())
            .map_err(|_| scrub_lock_poisoned())
    }

    pub(super) fn run_batch(
        &self,
        reader: &Arc<LocalGenerationReader>,
        active: &InstalledGeneration,
    ) -> Result<ManagedReplicaScrubReceipt> {
        let Some(enabled) = &self.enabled else {
            return Err(Error::CodedConflict {
                code: "REPLICA_SCRUB_DISABLED".into(),
                message: "managed replica progressive scrub is disabled".into(),
            });
        };
        let mut state = enabled.state.lock().map_err(|_| scrub_lock_poisoned())?;
        let digest = active.manifest.generation_digest.clone();
        let needs_rebind = state
            .bound
            .as_ref()
            .is_none_or(|bound| bound.generation_digest != digest);
        if needs_rebind {
            // Once the service activity fence has moved, the previous scrub
            // lease is no longer authoritative. Release it even if binding
            // the new session later fails, so retired storage is not pinned
            // indefinitely by a failed maintenance task.
            state.bound = None;
            let name = active
                .manifest
                .generation_name()
                .map_err(replication_error)?;
            let session = reader
                .begin_progressive_scrub_with_runtime(
                    &name,
                    &digest,
                    self.config.local(),
                    enabled.control_memory.clone(),
                    enabled.integrity_runtime.clone(),
                )
                .map_err(|failure| {
                    record_failure(&mut state.status, &digest, &failure);
                    replication_error(failure)
                })?;
            state.bound = Some(BoundSession {
                generation_digest: digest.clone(),
                session,
            });
        }
        let deadline = cognivium_common::Deadline::after(self.config.batch_deadline());
        let result = state
            .bound
            .as_mut()
            .ok_or_else(scrub_state_error)?
            .session
            .run_batch(deadline);
        match result {
            Ok(receipt) => {
                state.status.healthy = true;
                state.status.active_generation_digest = Some(digest);
                state.status.consecutive_failures = 0;
                state.status.last_success_millis = Some(now_millis());
                state.status.last_error_code = None;
                state.status.last_receipt = Some(receipt.clone());
                Ok(receipt)
            }
            Err(failure) => {
                record_failure(&mut state.status, &digest, &failure);
                Err(replication_error(failure))
            }
        }
    }
}

fn record_failure(status: &mut ManagedReplicaScrubStatus, digest: &Digest, error: &StableError) {
    status.healthy = false;
    status.active_generation_digest = Some(digest.clone());
    status.consecutive_failures = status.consecutive_failures.saturating_add(1);
    status.last_failure_millis = Some(now_millis());
    status.last_error_code = Some(error.code.clone());
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

fn scrub_lock_poisoned() -> Error {
    Error::RecoveryRequired {
        code: "REPLICA_SCRUB_LOCK_POISONED".into(),
        message: "managed replica scrub state lock is poisoned".into(),
    }
}

fn scrub_state_error() -> Error {
    Error::RecoveryRequired {
        code: "REPLICA_SCRUB_STATE".into(),
        message: "managed replica scrub session is absent after binding".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrub_config_defaults_disabled_and_validates_every_hard_boundary() {
        let resources = ResourceGovernorConfig::default();
        let local = LocalReplicationConfig::default();
        let valid = ReplicationScrubConfig::default()
            .validate(&resources, local)
            .unwrap();
        assert!(!valid.enabled);

        let mut disabled_oversized_memory = valid;
        disabled_oversized_memory.control_memory_hard_bytes = usize::MAX;
        disabled_oversized_memory.maximum_tree_memory_bytes = usize::MAX;
        disabled_oversized_memory
            .validate(&resources, local)
            .unwrap();

        let mut cases = Vec::new();
        let mut value = valid;
        value.enabled = true;
        value.control_memory_hard_bytes = 1;
        cases.push(value);
        let mut value = valid;
        value.enabled = true;
        value.maximum_tree_memory_bytes = 0;
        cases.push(value);
        let mut value = valid;
        value.maximum_payload_bytes_per_batch = 0;
        cases.push(value);
        let mut value = valid;
        value.maximum_leaves_per_batch = 0;
        cases.push(value);
        let mut value = valid;
        value.maximum_files_per_batch = 0;
        cases.push(value);
        let mut value = valid;
        value.maximum_files_per_batch = 2;
        cases.push(value);
        let mut value = valid;
        value.maximum_sidecar_bytes_per_open = 1;
        cases.push(value);
        let mut value = valid;
        value.sidecar_page_bytes = 4_095;
        cases.push(value);
        let mut value = valid;
        value.sidecar_cache_slots = 1;
        cases.push(value);
        let mut value = valid;
        value.batch_deadline_millis = MINIMUM_BATCH_DEADLINE_MILLIS - 1;
        cases.push(value);
        let mut value = valid;
        value.interval_millis = MINIMUM_SCHEDULE_MILLIS - 1;
        cases.push(value);
        let mut value = valid;
        value.failure_backoff_millis = MAXIMUM_SCHEDULE_MILLIS + 1;
        cases.push(value);

        for value in cases {
            assert!(value.validate(&resources, local).is_err());
        }
    }
}
