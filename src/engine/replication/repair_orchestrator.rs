use std::{fmt, time::Duration};

use cognivium_common::{Deadline, Digest, Result as StableResult};
use cognivium_replication_local::{
    GenerationRepairExecutionLimits, GenerationRepairExecutionStep, GenerationRepairExtentRequest,
    GenerationRepairExtentResponse, GenerationRepairExtentSource, GenerationRepairPlanLimits,
    GenerationRepairPlanningLimits, GenerationRepairSemanticLimits,
    GenerationRepairSemanticProfile, GenerationRepairSemanticReceipt,
    GenerationRepairSemanticRequest, GenerationRepairSemanticVerifier, GenerationRepairSource,
    GenerationRepairWorkspaceProgress,
};
use cognivium_resource_governor::{
    DeviceIoOperationLimits, OPERATION_OBSERVER_MEMORY_BYTES, ResourceGovernor,
    ResourceGovernorConfig,
};
use serde::Serialize;

use super::install::ManagedGenerationRuntime;
use super::*;

const DEFAULT_LOGICAL_BYTES: u64 = 256 * 1024 * 1024 * 1024 * 1024;
const DEFAULT_SIDECAR_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const DEFAULT_SEMANTIC_IO_BYTES: u64 = 256 * 1024 * 1024 * 1024;
const DEFAULT_SEMANTIC_METADATA_OPERATIONS: u64 = 10_000_000;
const DEFAULT_SEMANTIC_ELAPSED_MICROS: u64 = 30 * 60 * 1_000_000;
const DEFAULT_EXECUTION_HEADROOM_BYTES: usize = 512 * 1024 * 1024;

/// Complete bounded policy for one offline managed-replica repair operation.
#[derive(Debug, Clone, Copy)]
pub struct ManagedReplicaRepairConfig {
    pub logical_limits: GenerationRepairPlanLimits,
    pub planning_limits: GenerationRepairPlanningLimits,
    pub execution_limits: GenerationRepairExecutionLimits,
    pub semantic: EngineRepairSemanticConfig,
    pub operation_memory_hard_bytes: usize,
    pub planning_memory_hard_bytes: usize,
    pub execution_memory_hard_bytes: usize,
}

impl ManagedReplicaRepairConfig {
    /// Conservative production policy derived from the database's own
    /// retained-memory contract. Operators may tighten any individual limit.
    pub fn for_database(database: &DatabaseConfig) -> Result<Self> {
        let semantic_resident = database
            .resources
            .retained_memory_hard_bytes
            .checked_add(OPERATION_OBSERVER_MEMORY_BYTES)
            .ok_or_else(|| Error::InvalidInput("repair semantic memory overflows".into()))?;
        let execution_memory_hard_bytes = semantic_resident
            .checked_add(DEFAULT_EXECUTION_HEADROOM_BYTES)
            .ok_or_else(|| Error::InvalidInput("repair execution memory overflows".into()))?;
        let operation_memory_hard_bytes = execution_memory_hard_bytes
            .checked_add(database.replication_generation.memory_hard_bytes)
            .and_then(|bytes| bytes.checked_add(OPERATION_OBSERVER_MEMORY_BYTES))
            .ok_or_else(|| Error::InvalidInput("repair operation memory overflows".into()))?;
        let io_limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: DEFAULT_SEMANTIC_IO_BYTES,
            maximum_metadata_operations: DEFAULT_SEMANTIC_METADATA_OPERATIONS,
        };
        let config = Self {
            logical_limits: GenerationRepairPlanLimits {
                maximum_files: 65_536,
                maximum_removed_files: 65_536,
                maximum_ranges: 1_048_576,
                maximum_differing_leaves: 16 * 1_048_576,
                maximum_payload_transfer_bytes: DEFAULT_LOGICAL_BYTES,
                maximum_sidecar_transfer_bytes: DEFAULT_SIDECAR_BYTES,
                maximum_network_bytes: DEFAULT_LOGICAL_BYTES,
                maximum_basis_copy_bytes: DEFAULT_LOGICAL_BYTES,
                maximum_output_bytes: DEFAULT_LOGICAL_BYTES,
            },
            planning_limits: GenerationRepairPlanningLimits::default(),
            execution_limits: GenerationRepairExecutionLimits {
                maximum_resident_bytes: execution_memory_hard_bytes,
                deadline_millis: 60 * 60 * 1_000,
                ..GenerationRepairExecutionLimits::default()
            },
            semantic: EngineRepairSemanticConfig {
                limits: GenerationRepairSemanticLimits {
                    maximum_resident_bytes: u64::try_from(semantic_resident).map_err(|_| {
                        Error::InvalidInput("repair semantic memory exceeds u64".into())
                    })?,
                    maximum_logical_read_bytes: DEFAULT_SEMANTIC_IO_BYTES,
                    maximum_backend_read_bytes: DEFAULT_SEMANTIC_IO_BYTES,
                    maximum_metadata_operations: DEFAULT_SEMANTIC_METADATA_OPERATIONS,
                    maximum_elapsed_micros: DEFAULT_SEMANTIC_ELAPSED_MICROS,
                },
                io_limits,
                query_limits: RepairQueryOracleLimits {
                    maximum_index_candidates: 1_024,
                    maximum_index_io_bytes: 64 * 1024 * 1024 * 1024,
                    maximum_witness_bytes: 8 * 1024 * 1024,
                },
            },
            operation_memory_hard_bytes,
            planning_memory_hard_bytes: GenerationRepairPlanningLimits::default()
                .maximum_resident_bytes,
            execution_memory_hard_bytes,
        };
        config.validate(database)?;
        Ok(config)
    }

    pub fn validate(self, database: &DatabaseConfig) -> Result<Self> {
        self.logical_limits.validate().map_err(replication_error)?;
        self.planning_limits.validate().map_err(replication_error)?;
        self.execution_limits
            .validate()
            .map_err(replication_error)?;
        self.semantic.limits.validate().map_err(replication_error)?;
        self.semantic.io_limits.validate().map_err(resource_error)?;
        self.semantic.query_limits.validate()?;
        if self.planning_memory_hard_bytes < self.planning_limits.maximum_resident_bytes
            || self.execution_memory_hard_bytes < self.execution_limits.maximum_resident_bytes
        {
            return Err(Error::InvalidInput(
                "repair phase memory pools do not cover their configured resident limits".into(),
            ));
        }
        let semantic_resident = usize::try_from(self.semantic.limits.maximum_resident_bytes)
            .map_err(|_| {
                Error::InvalidInput("repair semantic memory exceeds address space".into())
            })?;
        if self.execution_memory_hard_bytes < semantic_resident {
            return Err(Error::InvalidInput(
                "repair execution memory does not cover semantic verification".into(),
            ));
        }
        let semantic_minimum = database
            .resources
            .retained_memory_hard_bytes
            .checked_add(OPERATION_OBSERVER_MEMORY_BYTES)
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| Error::InvalidInput("repair semantic memory overflows".into()))?;
        if self.semantic.limits.maximum_resident_bytes < semantic_minimum
            || self.semantic.limits.maximum_logical_read_bytes
                < self.semantic.io_limits.maximum_admitted_data_bytes
            || self.semantic.limits.maximum_backend_read_bytes
                < self.semantic.io_limits.maximum_admitted_data_bytes
            || self.semantic.limits.maximum_metadata_operations
                < self.semantic.io_limits.maximum_metadata_operations
        {
            return Err(Error::InvalidInput(
                "repair semantic policy does not cover its child resources".into(),
            ));
        }
        let execution_micros = self
            .execution_limits
            .deadline_millis
            .checked_mul(1_000)
            .ok_or_else(|| Error::InvalidInput("repair execution deadline overflows".into()))?;
        if self.semantic.limits.maximum_elapsed_micros > execution_micros {
            return Err(Error::InvalidInput(
                "repair semantic deadline exceeds the execution contract".into(),
            ));
        }
        let maximum_phase = self
            .planning_memory_hard_bytes
            .max(self.execution_memory_hard_bytes);
        let required_operation = maximum_phase
            .checked_add(database.replication_generation.memory_hard_bytes)
            .and_then(|bytes| bytes.checked_add(OPERATION_OBSERVER_MEMORY_BYTES))
            .ok_or_else(|| Error::InvalidInput("repair operation memory overflows".into()))?;
        if self.operation_memory_hard_bytes < required_operation {
            return Err(Error::InvalidInput(
                "repair operation memory does not cover one phase, integrity memory and observer"
                    .into(),
            ));
        }
        let operation_resources = self.operation_resources(database)?;
        operation_resources
            .validate_child_memory_limit(database.replication_generation.memory_hard_bytes)
            .map_err(resource_error)?;
        operation_resources
            .validate_child_memory_limit(self.planning_memory_hard_bytes)
            .map_err(resource_error)?;
        operation_resources
            .validate_child_memory_limit(self.execution_memory_hard_bytes)
            .map_err(resource_error)?;
        Ok(self)
    }

    pub(super) fn operation_resources(
        self,
        database: &DatabaseConfig,
    ) -> Result<ResourceGovernorConfig> {
        let mut resources = database.resources.clone();
        resources.retained_memory_hard_bytes = self.operation_memory_hard_bytes;
        resources.validate().map_err(resource_error)?;
        Ok(resources)
    }
}

#[derive(Clone, Copy)]
pub struct ManagedReplicaRepairRequest<'a> {
    pub source: &'a dyn GenerationRepairSource,
    pub config: ManagedReplicaRepairConfig,
    pub deadline: Deadline,
}

impl fmt::Debug for ManagedReplicaRepairRequest<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedReplicaRepairRequest")
            .field("source", &"[REDACTED]")
            .field("config", &self.config)
            .field("deadline", &self.deadline)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ManagedReplicaRepairReceipt {
    AlreadyCurrent {
        head: u64,
        generation_name: String,
        generation_digest: Digest,
        receiver_state_digest: Digest,
    },
    Published(Box<ManagedReplicaRepairPublishedReceipt>),
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairPublishedReceipt {
    pub previous_head: u64,
    pub installed_head: u64,
    pub previous_generation_name: String,
    pub installed_generation_name: String,
    pub basis_generation_digest: Digest,
    pub source_generation_digest: Digest,
    pub source_receiver_state_digest: Digest,
    pub planning_session_digest: Digest,
    pub logical_plan_digest: Digest,
    pub execution_digest: Digest,
    pub resumed_workspace: bool,
    pub progress_before: GenerationRepairWorkspaceProgress,
    pub progress_after_execution: GenerationRepairWorkspaceProgress,
    pub execution_steps: u64,
    pub file_steps: u64,
    pub range_steps: u64,
    pub step_payload_bytes: u64,
    pub planned_candidate_files: u64,
    pub planned_patch_files: u64,
    pub planned_source_sidecar_bytes: u64,
    pub planned_compared_nodes: u64,
    pub planned_ranges: u64,
    pub planned_differing_leaves: u64,
    pub admitted_resident_bytes: usize,
    pub admitted_capacity_bytes: u64,
    pub device_read_upper_bound: u64,
    pub device_write_upper_bound: u64,
    pub semantic_receipt: GenerationRepairSemanticReceipt,
    pub publication_journal_digest: Digest,
    pub publication_journal_sequence: u64,
    pub publication_audit_digest: Digest,
    pub publication_audit_sequence: u64,
}

impl Database {
    /// Repairs one offline managed replica from the current immutable source
    /// generation, resuming an authenticated workspace when possible.
    pub fn repair_managed_replica(
        database: DatabaseConfig,
        request: ManagedReplicaRepairRequest<'_>,
    ) -> Result<ManagedReplicaRepairReceipt> {
        Self::repair_managed_replica_with_runtime(database, request, DatabaseRuntime::default())
    }

    pub fn repair_managed_replica_with_runtime(
        database: DatabaseConfig,
        request: ManagedReplicaRepairRequest<'_>,
        runtime: DatabaseRuntime,
    ) -> Result<ManagedReplicaRepairReceipt> {
        if database.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "managed replica repair requires ReadOnlyReplica configuration".into(),
            ));
        }
        request.deadline.check().map_err(replication_error)?;
        let repair = request.config.validate(&database)?;

        let managed_root = database.data_dir.clone();
        let root_io = runtime.acquire_existing_directory(&managed_root, &database.resources.io)?;
        let resources = ResourceGovernor::with_device_io(
            repair.operation_resources(&database)?,
            root_io.clone(),
        )
        .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &database.replication_generation,
            &resources,
            runtime.integrity_tree_registry(),
        )?;
        let planning_memory = resources
            .memory_pool(repair.planning_memory_hard_bytes)
            .map_err(resource_error)?;
        let execution_memory = resources
            .memory_pool(repair.execution_memory_hard_bytes)
            .map_err(resource_error)?;
        let mut store =
            generation_runtime.open_store(&managed_root, root_io, database.replication)?;
        request.deadline.check().map_err(replication_error)?;
        let source_manifest = request
            .source
            .current_manifest(request.deadline)
            .map_err(replication_error)?;
        source_manifest.validate().map_err(replication_error)?;
        let basis = store.current().map_err(replication_error)?.ok_or_else(|| {
            Error::IncompatibleFormat("managed replica has no current generation".into())
        })?;
        if source_manifest == basis.manifest {
            return Ok(ManagedReplicaRepairReceipt::AlreadyCurrent {
                head: basis.manifest.receiver.installed_head,
                generation_name: basis
                    .manifest
                    .generation_name()
                    .map_err(replication_error)?,
                generation_digest: basis.manifest.generation_digest,
                receiver_state_digest: basis.manifest.receiver_state_digest,
            });
        }
        require_semantic_time(
            request.deadline,
            repair.semantic.limits.maximum_elapsed_micros,
        )?;

        let bounded_source = DeadlineBoundExtentSource {
            inner: request.source,
            deadline: request.deadline,
        };
        let mut planning_limits = repair.planning_limits;
        planning_limits.deadline_millis = planning_limits
            .deadline_millis
            .min(remaining_millis(request.deadline)?);
        let planning = store
            .plan_generation_repair_from_source(
                &basis,
                &source_manifest,
                &bounded_source,
                repair.logical_limits,
                planning_limits,
                &planning_memory,
            )
            .map_err(replication_error)?;
        request.deadline.check().map_err(replication_error)?;
        require_semantic_time(
            request.deadline,
            repair.semantic.limits.maximum_elapsed_micros,
        )?;

        let verifier = EngineRepairSemanticVerifier::new(
            database.clone(),
            runtime,
            &source_manifest,
            repair.semantic,
        )?;
        let execution = store
            .preview_generation_repair_execution(
                &basis,
                &source_manifest,
                &planning.plan,
                verifier.semantic_profile().clone(),
                repair.execution_limits,
            )
            .map_err(replication_error)?;
        let resumed_workspace = store
            .generation_repair_workspace_exists(&execution.execution_digest)
            .map_err(replication_error)?;
        let mut workspace = if resumed_workspace {
            store
                .resume_generation_repair_workspace(&execution.execution_digest, &execution_memory)
                .map_err(replication_error)?
        } else {
            let admission = store
                .admit_generation_repair(
                    &basis,
                    source_manifest.clone(),
                    planning.plan.clone(),
                    verifier.semantic_profile().clone(),
                    repair.execution_limits,
                    &execution_memory,
                )
                .map_err(replication_error)?;
            if admission.execution_plan() != &execution {
                return Err(corrupt_message(
                    "repair execution identity changed between preview and admission",
                ));
            }
            store
                .begin_generation_repair_workspace(admission)
                .map_err(replication_error)?
        };
        let progress_before = workspace.progress().clone();
        let admitted_resident_bytes = workspace.reserved_memory_bytes();
        let admitted_capacity_bytes = workspace.reserved_capacity_bytes();
        let mut counters = StepCounters::default();
        loop {
            request.deadline.check().map_err(replication_error)?;
            match workspace
                .execute_next_file(&bounded_source)
                .map_err(replication_error)?
            {
                GenerationRepairExecutionStep::RangeCompleted(receipt) => {
                    counters.record_range(receipt.durable_payload_bytes)?;
                }
                GenerationRepairExecutionStep::FileCompleted(receipt) => {
                    counters.record_file(receipt.durable_payload_bytes)?;
                }
                GenerationRepairExecutionStep::AllFilesDurable { .. } => break,
            }
        }
        let progress_after_execution = workspace.progress().clone();
        request.deadline.check().map_err(replication_error)?;
        let bounded_verifier = DeadlineBoundSemanticVerifier {
            inner: &verifier,
            deadline: request.deadline,
        };
        let publication = store
            .publish_generation_repair(workspace, &bounded_verifier)
            .map_err(replication_error)?;
        request.deadline.check().map_err(replication_error)?;
        let installed_generation_name = publication
            .installed
            .manifest
            .generation_name()
            .map_err(replication_error)?;
        Ok(ManagedReplicaRepairReceipt::Published(Box::new(
            ManagedReplicaRepairPublishedReceipt {
                previous_head: basis.manifest.receiver.installed_head,
                installed_head: publication.installed.manifest.receiver.installed_head,
                previous_generation_name: publication.previous_generation_name,
                installed_generation_name,
                basis_generation_digest: basis.manifest.generation_digest,
                source_generation_digest: source_manifest.generation_digest,
                source_receiver_state_digest: source_manifest.receiver_state_digest,
                planning_session_digest: planning.planning_session_digest,
                logical_plan_digest: planning.plan.plan_digest,
                execution_digest: execution.execution_digest,
                resumed_workspace,
                progress_before,
                progress_after_execution,
                execution_steps: counters.steps,
                file_steps: counters.files,
                range_steps: counters.ranges,
                step_payload_bytes: counters.payload_bytes,
                planned_candidate_files: planning.candidate_file_count,
                planned_patch_files: planning.patch_file_count,
                planned_source_sidecar_bytes: planning.source_sidecar_bytes,
                planned_compared_nodes: planning.compared_nodes,
                planned_ranges: planning.range_count,
                planned_differing_leaves: planning.differing_leaf_count,
                admitted_resident_bytes,
                admitted_capacity_bytes,
                device_read_upper_bound: execution.device_read_bytes,
                device_write_upper_bound: execution.device_write_bytes,
                semantic_receipt: publication.semantic_receipt,
                publication_journal_digest: publication.publication_journal_digest,
                publication_journal_sequence: publication.publication_journal_sequence,
                publication_audit_digest: publication.publication_audit_digest,
                publication_audit_sequence: publication.publication_audit_sequence,
            },
        )))
    }
}

#[derive(Default)]
struct StepCounters {
    steps: u64,
    files: u64,
    ranges: u64,
    payload_bytes: u64,
}

impl StepCounters {
    fn record_file(&mut self, bytes: u64) -> Result<()> {
        self.steps = checked_increment(self.steps, "repair execution step")?;
        self.files = checked_increment(self.files, "repair file step")?;
        self.payload_bytes = checked_add(self.payload_bytes, bytes, "repair step payload")?;
        Ok(())
    }

    fn record_range(&mut self, bytes: u64) -> Result<()> {
        self.steps = checked_increment(self.steps, "repair execution step")?;
        self.ranges = checked_increment(self.ranges, "repair range step")?;
        self.payload_bytes = checked_add(self.payload_bytes, bytes, "repair step payload")?;
        Ok(())
    }
}

struct DeadlineBoundExtentSource<'a> {
    inner: &'a dyn GenerationRepairSource,
    deadline: Deadline,
}

impl fmt::Debug for DeadlineBoundExtentSource<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeadlineBoundExtentSource")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl GenerationRepairExtentSource for DeadlineBoundExtentSource<'_> {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> StableResult<GenerationRepairExtentResponse> {
        let bounded = GenerationRepairExtentRequest::new(
            request.identity.clone(),
            request.deadline.min(self.deadline),
            request.maximum_response_header_bytes,
        )?;
        self.inner.open_extent(&bounded)
    }
}

struct DeadlineBoundSemanticVerifier<'a> {
    inner: &'a EngineRepairSemanticVerifier,
    deadline: Deadline,
}

impl fmt::Debug for DeadlineBoundSemanticVerifier<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeadlineBoundSemanticVerifier")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl GenerationRepairSemanticVerifier for DeadlineBoundSemanticVerifier<'_> {
    fn profile(&self) -> StableResult<GenerationRepairSemanticProfile> {
        Ok(self.inner.semantic_profile().clone())
    }

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> StableResult<GenerationRepairSemanticReceipt> {
        self.inner.verify(&GenerationRepairSemanticRequest {
            candidate_root: request.candidate_root,
            source_manifest: request.source_manifest,
            execution_digest: request.execution_digest,
            profile: request.profile,
            deadline: request.deadline.min(self.deadline),
            memory: request.memory,
        })
    }
}

fn require_semantic_time(deadline: Deadline, micros: u64) -> Result<()> {
    deadline.check().map_err(replication_error)?;
    if deadline.remaining() < Duration::from_micros(micros) {
        return Err(Error::DeadlineExceeded);
    }
    Ok(())
}

fn remaining_millis(deadline: Deadline) -> Result<u64> {
    deadline.check().map_err(replication_error)?;
    Ok(u64::try_from(deadline.remaining().as_millis())
        .unwrap_or(u64::MAX)
        .max(1))
}

fn checked_increment(value: u64, label: &str) -> Result<u64> {
    checked_add(value, 1, label)
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| Error::InvalidInput(format!("{label} overflows")))
}
