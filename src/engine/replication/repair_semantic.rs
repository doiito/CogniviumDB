use std::time::{Duration, Instant};

use cognivium_common::{Digest, Result as StableResult, StableError};
use cognivium_replication_local::{
    GenerationRepairSemanticLimits, GenerationRepairSemanticProfile,
    GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest,
    GenerationRepairSemanticVerifier, ReplicaGenerationManifest,
};
use cognivium_resource_governor::{DeviceIoOperationLimits, OPERATION_OBSERVER_MEMORY_BYTES};

use super::*;

const PROFILE_ID_PREFIX: &str = "cognivium.engine-repair.v1";
const PROFILE_CONFIG_DOMAIN: &[u8] = b"cognivium.engine-repair.profile-config.v1\0";

/// Explicit, finite resource policy for one Engine semantic proof.
#[derive(Debug, Clone, Copy)]
pub struct EngineRepairSemanticConfig {
    pub limits: GenerationRepairSemanticLimits,
    pub io_limits: DeviceIoOperationLimits,
    pub query_limits: RepairQueryOracleLimits,
}

/// Production Engine implementation of the generation repair semantic port.
#[derive(Debug, Clone)]
pub struct EngineRepairSemanticVerifier {
    database_config: DatabaseConfig,
    runtime: DatabaseRuntime,
    source_generation_digest: Digest,
    source_receiver_state_digest: Digest,
    profile: GenerationRepairSemanticProfile,
    io_limits: DeviceIoOperationLimits,
    query_limits: RepairQueryOracleLimits,
}

impl EngineRepairSemanticVerifier {
    pub fn new(
        database_config: DatabaseConfig,
        runtime: DatabaseRuntime,
        source_manifest: &ReplicaGenerationManifest,
        config: EngineRepairSemanticConfig,
    ) -> Result<Self> {
        if database_config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "Engine repair verifier requires ReadOnlyReplica access mode".into(),
            ));
        }
        database_config
            .resources
            .validate()
            .map_err(resource_error)?;
        source_manifest.validate().map_err(replication_error)?;
        super::install::validate_generation_context_mode(&database_config, source_manifest)?;
        config.limits.validate().map_err(replication_error)?;
        config.io_limits.validate().map_err(resource_error)?;
        config.query_limits.validate()?;

        let minimum_resident = database_config
            .resources
            .retained_memory_hard_bytes
            .checked_add(OPERATION_OBSERVER_MEMORY_BYTES)
            .ok_or_else(|| {
                Error::InvalidInput("Engine repair resident memory requirement overflows".into())
            })?;
        let minimum_resident = u64::try_from(minimum_resident)
            .map_err(|_| Error::InvalidInput("Engine repair resident memory exceeds u64".into()))?;
        if config.limits.maximum_resident_bytes < minimum_resident
            || config.limits.maximum_logical_read_bytes
                < config.io_limits.maximum_admitted_data_bytes
            || config.limits.maximum_backend_read_bytes
                < config.io_limits.maximum_admitted_data_bytes
            || config.limits.maximum_metadata_operations
                < config.io_limits.maximum_metadata_operations
        {
            return Err(Error::InvalidInput(
                "Engine repair semantic limits do not cover their child resource policies".into(),
            ));
        }
        let profile = GenerationRepairSemanticProfile::new(profile_id(config)?, config.limits)
            .map_err(replication_error)?;
        Ok(Self {
            database_config,
            runtime,
            source_generation_digest: source_manifest.generation_digest.clone(),
            source_receiver_state_digest: source_manifest.receiver_state_digest.clone(),
            profile,
            io_limits: config.io_limits,
            query_limits: config.query_limits,
        })
    }

    pub fn semantic_profile(&self) -> &GenerationRepairSemanticProfile {
        &self.profile
    }

    fn verify_inner(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> StableResult<GenerationRepairSemanticReceipt> {
        request.deadline.check()?;
        if request.source_manifest.generation_digest != self.source_generation_digest
            || request.source_manifest.receiver_state_digest != self.source_receiver_state_digest
        {
            return Err(stable_conflict(
                "repair semantic verifier is bound to a different source generation",
            ));
        }
        let started = Instant::now();
        let semantic_deadline = request.deadline.min(Deadline::after(Duration::from_micros(
            self.profile.limits.maximum_elapsed_micros,
        )));
        let proof = Database::verify_repair_candidate_core(RepairCandidateCoreRequest {
            config: &self.database_config,
            runtime: &self.runtime,
            candidate_root: request.candidate_root,
            source_manifest: request.source_manifest,
            parent_memory: request.memory,
            io_limits: self.io_limits,
            query_limits: self.query_limits,
            deadline: semantic_deadline,
        })
        .map_err(stable_engine_error)?;
        semantic_deadline.check()?;
        let io = proof.governed_io;
        if io.completed_write_bytes != 0
            || io.completed_unclassified_bytes != 0
            || io.completed_data_bytes != io.completed_read_bytes
            || io.completed_read_bytes > io.admitted_data_bytes
            || io.bootstrap_metadata_operations > io.metadata_operations
            || io.bootstrap_metadata_operations != proof.resolver.metadata_operations
            || !proof.resolver.complete
            || io.failed_operations != 0
            || io.cancelled_operations != 0
        {
            return Err(stable_invalid(
                "repair semantic proof contains non-read or inconsistent device I/O",
            ));
        }
        let elapsed_micros = u64::try_from(started.elapsed().as_micros()).map_err(|_| {
            stable_invalid("repair semantic elapsed time exceeds the receipt representation")
        })?;
        let resident_bytes = u64::try_from(request.memory.usage().peak).map_err(|_| {
            stable_invalid("repair semantic resident peak exceeds the receipt representation")
        })?;
        GenerationRepairSemanticReceipt::new(
            request,
            proof.authority.database_format,
            proof.authority.authority_digest,
            resident_bytes,
            io.admitted_data_bytes,
            io.completed_read_bytes,
            io.metadata_operations,
            io.bootstrap_metadata_operations,
            proof.resolver.complete,
            elapsed_micros,
        )
    }
}

fn profile_id(config: EngineRepairSemanticConfig) -> Result<String> {
    let candidates = u64::try_from(config.query_limits.maximum_index_candidates).map_err(|_| {
        Error::InvalidInput("Engine repair query candidate limit exceeds u64".into())
    })?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(PROFILE_CONFIG_DOMAIN);
    for value in [
        config.io_limits.maximum_admitted_data_bytes,
        config.io_limits.maximum_metadata_operations,
        candidates,
        config.query_limits.maximum_index_io_bytes,
        config.query_limits.maximum_witness_bytes,
    ] {
        hasher.update(&value.to_be_bytes());
    }
    Ok(format!(
        "{PROFILE_ID_PREFIX}.{}",
        hasher.finalize().to_hex()
    ))
}

impl GenerationRepairSemanticVerifier for EngineRepairSemanticVerifier {
    fn profile(&self) -> StableResult<GenerationRepairSemanticProfile> {
        Ok(self.profile.clone())
    }

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> StableResult<GenerationRepairSemanticReceipt> {
        self.verify_inner(request)
    }
}

fn stable_engine_error(error: Error) -> StableError {
    match error {
        Error::DeadlineExceeded => {
            StableError::new("DEADLINE_EXCEEDED", "repair semantic deadline exceeded")
        }
        Error::Backpressure { code, message } | Error::RecoveryRequired { code, message } => {
            StableError {
                code,
                message,
                retryable: true,
            }
        }
        Error::CodedConflict { code, message } => StableError::new(code, message),
        Error::Conflict(_) | Error::AlreadyOpen(_) => {
            stable_conflict("repair semantic candidate conflicts with active state")
        }
        Error::Corruption { .. } | Error::IncompatibleFormat(_) => StableError::new(
            "REPLICA_REPAIR_SEMANTIC_CORRUPT",
            "repair semantic candidate proof failed",
        ),
        Error::Io(_) => StableError::new(
            "REPLICA_REPAIR_SEMANTIC_IO",
            "repair semantic candidate I/O failed",
        ),
        other => StableError::new(
            "REPLICA_REPAIR_SEMANTIC_ENGINE",
            format!("repair semantic Engine verification failed: {other}"),
        ),
    }
}

fn stable_invalid(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_SEMANTIC_ENGINE", message)
}

fn stable_conflict(message: impl Into<String>) -> StableError {
    StableError::new("REPLICA_REPAIR_SEMANTIC_CONFLICT", message)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, path::PathBuf};

    use cognivium_common::SharedMemoryBudget;
    use cognivium_replication_api::{LineageId, SourceId};
    use cognivium_replication_local::{
        GenerationRepairExecutionLimits, GenerationRepairExecutionStep,
        GenerationRepairExtentSourceIdentity, GenerationRepairPlanLimits,
        GenerationRepairSemanticRequest, LocalGenerationRepairExtentSource, LocalGenerationStore,
        LocalPackageStore, ReplicaGenerationManifest, plan_generation_repair,
        verify_repair_semantics,
    };
    use cognivium_resource_governor::DeviceIoGovernor;

    use super::*;

    fn persistent_directory() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap()
    }

    fn snapshot(root: &std::path::Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn visit(
            root: &std::path::Path,
            directory: &std::path::Path,
            found: &mut BTreeMap<PathBuf, Option<Vec<u8>>>,
        ) {
            for entry in fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let relative = path.strip_prefix(root).unwrap().to_path_buf();
                let kind = entry.file_type().unwrap();
                assert!(!kind.is_symlink());
                if kind.is_dir() {
                    found.insert(relative, None);
                    visit(root, &path, found);
                } else {
                    assert!(kind.is_file());
                    found.insert(relative, Some(fs::read(path).unwrap()));
                }
            }
        }
        let mut found = BTreeMap::new();
        visit(root, root, &mut found);
        found
    }

    fn verifier_config(database: &DatabaseConfig) -> EngineRepairSemanticConfig {
        let io_limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1024 * 1024 * 1024,
            maximum_metadata_operations: 1_000_000,
        };
        EngineRepairSemanticConfig {
            limits: GenerationRepairSemanticLimits {
                maximum_resident_bytes: u64::try_from(
                    database.resources.retained_memory_hard_bytes + OPERATION_OBSERVER_MEMORY_BYTES,
                )
                .unwrap(),
                maximum_logical_read_bytes: io_limits.maximum_admitted_data_bytes,
                maximum_backend_read_bytes: io_limits.maximum_admitted_data_bytes,
                maximum_metadata_operations: io_limits.maximum_metadata_operations,
                maximum_elapsed_micros: 120_000_000,
            },
            io_limits,
            query_limits: RepairQueryOracleLimits {
                maximum_index_candidates: 64,
                maximum_index_io_bytes: 64 * 1024 * 1024,
                maximum_witness_bytes: 1024 * 1024,
            },
        }
    }

    #[test]
    fn real_engine_adapter_issues_bound_readonly_receipt() {
        let source_root = persistent_directory();
        let backup_parent = persistent_directory();
        let backup = backup_parent.path().join("repair-semantic-backup");
        let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
        source
            .ingest(
                "repair-semantic",
                "seed",
                super::super::super::tests::input(),
            )
            .unwrap();
        source.backup(&backup).unwrap();
        drop(source);

        let replica_parent = persistent_directory();
        let replica_root = replica_parent.path().join("repair-semantic-replica");
        let mut database_config = DatabaseConfig::new(&replica_root);
        database_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let seeded = Database::initialize_managed_replica(
            database_config.clone(),
            ManagedReplicaSeedRequest {
                backup_directory: backup,
                lineage_id: LineageId::parse("repair-semantic-lineage").unwrap(),
                source_id: SourceId::parse("repair-semantic-source").unwrap(),
                term: 1,
            },
        )
        .unwrap();
        let candidate = replica_root
            .join("generations")
            .join(seeded.generation_name);
        let manifest: ReplicaGenerationManifest =
            serde_json::from_slice(&fs::read(candidate.join("GENERATION.json")).unwrap()).unwrap();
        let policy = verifier_config(&database_config);
        let verifier = EngineRepairSemanticVerifier::new(
            database_config.clone(),
            DatabaseRuntime::default(),
            &manifest,
            policy,
        )
        .unwrap();
        let resident = usize::try_from(policy.limits.maximum_resident_bytes).unwrap();
        let parent = SharedMemoryBudget::new(resident);
        let memory = parent.reserve(resident).unwrap().into_prepaid_budget();
        let execution_digest = Digest::blake3(b"real-engine-semantic-execution");
        let request = GenerationRepairSemanticRequest {
            candidate_root: &candidate,
            source_manifest: &manifest,
            execution_digest: &execution_digest,
            profile: verifier.semantic_profile(),
            deadline: Deadline::after(Duration::from_secs(120)),
            memory: &memory,
        };
        let before = snapshot(&candidate);
        let receipt = verify_repair_semantics(&verifier, &request).unwrap();
        assert!(receipt.profile_id.starts_with(PROFILE_ID_PREFIX));
        assert_eq!(receipt.generation_digest, manifest.generation_digest);
        assert_eq!(
            receipt.receiver_state_digest,
            manifest.receiver_state_digest
        );
        assert_eq!(receipt.database_format, "cogniviumdb/format-1/wal-1");
        assert!(receipt.resident_bytes >= OPERATION_OBSERVER_MEMORY_BYTES as u64);
        assert!(receipt.logical_read_bytes >= receipt.backend_read_bytes);
        assert!(receipt.backend_read_bytes > 0);
        assert!(receipt.metadata_operations > 0);
        assert_eq!(receipt.bootstrap_metadata_operations, 1);
        assert_eq!(snapshot(&candidate), before);
        assert_eq!(memory.usage().used, 0);

        let mut different_child_policy = policy;
        different_child_policy.query_limits.maximum_index_candidates += 1;
        let different_child = EngineRepairSemanticVerifier::new(
            database_config.clone(),
            DatabaseRuntime::default(),
            &manifest,
            different_child_policy,
        )
        .unwrap();
        assert_ne!(
            verifier.semantic_profile().profile_digest,
            different_child.semantic_profile().profile_digest
        );

        let mut tiny_io_policy = policy;
        tiny_io_policy.io_limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1,
            maximum_metadata_operations: 1,
        };
        let tiny_io = EngineRepairSemanticVerifier::new(
            database_config.clone(),
            DatabaseRuntime::default(),
            &manifest,
            tiny_io_policy,
        )
        .unwrap();
        let tiny_request = GenerationRepairSemanticRequest {
            candidate_root: &candidate,
            source_manifest: &manifest,
            execution_digest: &execution_digest,
            profile: tiny_io.semantic_profile(),
            deadline: Deadline::after(Duration::from_secs(120)),
            memory: &memory,
        };
        assert!(verify_repair_semantics(&tiny_io, &tiny_request).is_err());
        let expired_request = GenerationRepairSemanticRequest {
            candidate_root: &candidate,
            source_manifest: &manifest,
            execution_digest: &execution_digest,
            profile: verifier.semantic_profile(),
            deadline: Deadline::after(Duration::ZERO),
            memory: &memory,
        };
        assert!(verify_repair_semantics(&verifier, &expired_request).is_err());
        assert_eq!(snapshot(&candidate), before);

        let mut other_receiver = manifest.receiver.clone();
        other_receiver.revision += 1;
        let other_manifest = ReplicaGenerationManifest::new(
            manifest.parent_generation_digest.clone(),
            other_receiver,
            manifest.files.clone(),
        )
        .unwrap();
        let wrong_request = GenerationRepairSemanticRequest {
            candidate_root: &candidate,
            source_manifest: &other_manifest,
            execution_digest: &execution_digest,
            profile: verifier.semantic_profile(),
            deadline: Deadline::after(Duration::from_secs(120)),
            memory: &memory,
        };
        let error = verify_repair_semantics(&verifier, &wrong_request).unwrap_err();
        assert_eq!(error.code, "REPLICA_REPAIR_SEMANTIC_CONFLICT");
        assert_eq!(snapshot(&candidate), before);

        let mut insufficient = policy;
        insufficient.limits.maximum_backend_read_bytes -= 1;
        assert!(
            EngineRepairSemanticVerifier::new(
                database_config.clone(),
                DatabaseRuntime::default(),
                &manifest,
                insufficient,
            )
            .is_err()
        );
        database_config.access_mode = DatabaseAccessMode::ReadWrite;
        assert!(
            EngineRepairSemanticVerifier::new(
                database_config,
                DatabaseRuntime::default(),
                &manifest,
                policy,
            )
            .is_err()
        );
        drop(memory);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn real_engine_adapter_authorizes_complete_flat_repair_publication() {
        let source_root = persistent_directory();
        let backup_parent = persistent_directory();
        let backup = backup_parent.path().join("repair-publication-backup");
        let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
        source
            .ingest(
                "repair-publication",
                "seed",
                super::super::super::tests::input(),
            )
            .unwrap();
        source.backup(&backup).unwrap();
        source
            .enable_replication_source(ReplicationSourceEnableRequest {
                backup_directory: backup.clone(),
                lineage_id: LineageId::parse("repair-publication-lineage").unwrap(),
                source_id: SourceId::parse("repair-publication-source").unwrap(),
                term: 1,
            })
            .unwrap();
        source
            .ingest(
                "repair-publication",
                "next",
                super::super::super::tests::input(),
            )
            .unwrap();
        source
            .export_replication_package(
                ReplicationExportRequest {
                    last_commit_seq: None,
                    target_page_bytes: 64 * 1024,
                    maximum_pages: 1024,
                    maximum_payload_bytes: 1024 * 1024 * 1024,
                    encoding: ReplicationExportEncoding::raw(),
                },
                Deadline::after(Duration::from_secs(120)),
            )
            .unwrap()
            .unwrap();

        let replicas_parent = persistent_directory();
        let target_root = replicas_parent.path().join("repair-publication-target");
        let remote_root = replicas_parent.path().join("repair-publication-remote");
        let mut target_config = DatabaseConfig::new(&target_root);
        target_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let mut remote_config = target_config.clone();
        remote_config.data_dir = remote_root.clone();
        let seed_request = ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("repair-publication-lineage").unwrap(),
            source_id: SourceId::parse("repair-publication-source").unwrap(),
            term: 1,
        };
        Database::initialize_managed_replica(target_config.clone(), seed_request.clone()).unwrap();
        Database::initialize_managed_replica(remote_config.clone(), seed_request).unwrap();

        let package_io = DeviceIoGovernor::new(target_config.resources.io.clone()).unwrap();
        let packages = LocalPackageStore::open(
            source_root.path().join(REPLICATION_DIRECTORY),
            package_io,
            target_config.replication,
        )
        .unwrap();
        let advanced = Database::install_managed_replica(
            remote_config.clone(),
            ManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: Deadline::after(Duration::from_secs(120)),
            },
        )
        .unwrap();
        assert_eq!(advanced.installed_head, 2);
        drop(packages);
        drop(source);

        let remote_io = DeviceIoGovernor::new(remote_config.resources.io.clone()).unwrap();
        let remote_store =
            LocalGenerationStore::open(&remote_root, remote_io, remote_config.replication).unwrap();
        let remote_generation = remote_store.current().unwrap().unwrap();
        drop(remote_store);
        let remote_before = snapshot(&remote_generation.path);

        let target_io = DeviceIoGovernor::new(target_config.resources.io.clone()).unwrap();
        let mut target_store =
            LocalGenerationStore::open(&target_root, target_io, target_config.replication).unwrap();
        let basis = target_store.current().unwrap().unwrap();
        assert_eq!(basis.manifest.receiver.installed_head, 1);
        let source_manifest = remote_generation.manifest.clone();
        let logical = plan_generation_repair(
            &basis.manifest,
            &source_manifest,
            Vec::new(),
            GenerationRepairPlanLimits {
                maximum_files: 65_536,
                maximum_removed_files: 65_536,
                maximum_ranges: 65_536,
                maximum_differing_leaves: 65_536,
                maximum_payload_transfer_bytes: 1024 * 1024 * 1024,
                maximum_sidecar_transfer_bytes: 1024 * 1024 * 1024,
                maximum_network_bytes: 2 * 1024 * 1024 * 1024,
                maximum_basis_copy_bytes: 1024 * 1024 * 1024,
                maximum_output_bytes: 2 * 1024 * 1024 * 1024,
            },
        )
        .unwrap();
        let semantic_policy = verifier_config(&target_config);
        let verifier = EngineRepairSemanticVerifier::new(
            target_config.clone(),
            DatabaseRuntime::default(),
            &source_manifest,
            semantic_policy,
        )
        .unwrap();
        let execution_limits = GenerationRepairExecutionLimits {
            maximum_resident_bytes: usize::try_from(
                semantic_policy.limits.maximum_resident_bytes + 512 * 1024 * 1024,
            )
            .unwrap(),
            deadline_millis: 10 * 60 * 1_000,
            ..GenerationRepairExecutionLimits::default()
        };
        let parent = SharedMemoryBudget::new(execution_limits.maximum_resident_bytes);
        let admission = target_store
            .admit_generation_repair(
                &basis,
                source_manifest.clone(),
                logical,
                verifier.semantic_profile().clone(),
                execution_limits,
                &parent,
            )
            .unwrap();
        let mut workspace = target_store
            .begin_generation_repair_workspace(admission)
            .unwrap();
        let identity = GenerationRepairExtentSourceIdentity::new(
            workspace.execution_plan().execution_digest.clone(),
            source_manifest.generation_digest.clone(),
            source_manifest.receiver_state_digest.clone(),
        )
        .unwrap();
        let remote_source = LocalGenerationRepairExtentSource::new(
            &remote_root,
            remote_generation.manifest.generation_name().unwrap(),
            identity,
            DeviceIoGovernor::new(remote_config.resources.io.clone()).unwrap(),
            remote_config.replication,
        )
        .unwrap()
        .begin_session(Deadline::after(Duration::from_secs(300)))
        .unwrap();
        loop {
            if matches!(
                workspace.execute_next_file(&remote_source).unwrap(),
                GenerationRepairExecutionStep::AllFilesDurable { .. }
            ) {
                break;
            }
        }
        let publication = target_store
            .publish_generation_repair(workspace, &verifier)
            .unwrap();
        assert_eq!(publication.installed.manifest, source_manifest);
        assert_eq!(
            publication.semantic_receipt.generation_digest,
            source_manifest.generation_digest
        );
        assert!(
            publication
                .semantic_receipt
                .profile_id
                .starts_with(PROFILE_ID_PREFIX)
        );
        assert!(publication.semantic_receipt.backend_read_bytes > 0);
        assert_eq!(snapshot(&remote_generation.path), remote_before);
        drop(remote_source);
        drop(target_store);
        assert_eq!(parent.usage().used, 0);

        let repaired = Database::open_managed_replica(target_config).unwrap();
        assert_eq!(repaired.verify().unwrap().commit_seq, 2);
        assert_eq!(
            repaired
                .current_claims("repair-publication", 2, None, 10)
                .unwrap()
                .len(),
            2
        );
    }
}
