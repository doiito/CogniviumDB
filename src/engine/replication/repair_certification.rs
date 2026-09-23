use cognivium_common::{Deadline, Digest};
use cognivium_replication_local::{
    GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest, verify_repair_semantics,
};
use cognivium_resource_governor::ResourceGovernor;
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationReceipt};
use serde::Serialize;

use crate::DeviceIdentityResolutionReceipt;

use super::install::ManagedGenerationRuntime;
use super::*;

const CERTIFICATION_FORMAT_VERSION: u16 = 1;
const CERTIFICATION_RESOURCE_FORMAT_VERSION: u16 = 2;
const CERTIFICATION_EXECUTION_DOMAIN: &[u8] =
    b"cognivium-managed-repair-semantic-certification-v1\0";

#[derive(Debug, Clone, Copy)]
pub struct ManagedReplicaRepairSemanticCertificationRequest {
    pub config: ManagedReplicaRepairConfig,
    pub generation_io_limits: DeviceIoOperationLimits,
    pub deadline: Deadline,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairSemanticCertificationResourceReceipt {
    pub format_version: u16,
    pub generation_maximum_admitted_data_bytes: u64,
    pub generation_maximum_metadata_operations: u64,
    pub generation_resolver: DeviceIdentityResolutionReceipt,
    pub generation_io: DeviceIoOperationReceipt,
    pub total_logical_read_bytes: u64,
    pub total_backend_read_bytes: u64,
    pub total_metadata_operations: u64,
    pub total_bootstrap_metadata_operations: u64,
    pub resolver_bootstrap_complete: bool,
    pub operation_memory_limit_bytes: usize,
    pub operation_memory_peak_bytes: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairSemanticCertificationReceipt {
    pub format_version: u16,
    pub generation_name: String,
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub semantic_profile_digest: Digest,
    pub proof_execution_digest: Digest,
    pub semantic_receipt: GenerationRepairSemanticReceipt,
    pub resources: ManagedReplicaRepairSemanticCertificationResourceReceipt,
}

impl Database {
    /// Runs the production repair semantic verifier against the immutable
    /// CURRENT generation while holding a shared managed-root lease.
    pub fn certify_managed_replica_repair_semantics(
        database: DatabaseConfig,
        request: ManagedReplicaRepairSemanticCertificationRequest,
    ) -> Result<ManagedReplicaRepairSemanticCertificationReceipt> {
        Self::certify_managed_replica_repair_semantics_with_runtime(
            database,
            request,
            DatabaseRuntime::default(),
        )
    }

    pub fn certify_managed_replica_repair_semantics_with_runtime(
        database: DatabaseConfig,
        request: ManagedReplicaRepairSemanticCertificationRequest,
        runtime: DatabaseRuntime,
    ) -> Result<ManagedReplicaRepairSemanticCertificationReceipt> {
        if database.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "repair semantic certification requires ReadOnlyReplica configuration".into(),
            ));
        }
        request.deadline.check().map_err(replication_error)?;
        request
            .generation_io_limits
            .validate()
            .map_err(resource_error)?;
        let repair = request.config.validate(&database)?;
        let semantic_bytes = usize::try_from(repair.semantic.limits.maximum_resident_bytes)
            .map_err(|_| {
                Error::InvalidInput("repair semantic memory exceeds address space".into())
            })?;

        let managed_root = database.data_dir.clone();
        let resolved = runtime.resolve_operation_device(
            &managed_root,
            &database.resources.io,
            request.generation_io_limits,
            request.deadline,
        )?;
        let root_io = resolved.governor().clone();
        let resources = ResourceGovernor::with_device_io(
            repair.operation_resources(&database)?,
            root_io.clone(),
        )
        .map_err(resource_error)?;
        let (generation_io, generation_observer) = root_io
            .observe_read_operation_with_bootstrap_metadata(
                resources.retained_memory(),
                request.generation_io_limits,
                request.deadline,
                resolved.receipt().metadata_operations,
            )
            .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &database.replication_generation,
            &resources,
            runtime.integrity_tree_registry(),
        )?;
        let semantic_pool = resources
            .memory_pool(semantic_bytes)
            .map_err(resource_error)?;
        let reader = generation_runtime.open_verification_reader(
            &managed_root,
            generation_io,
            database.replication,
        )?;
        let current = reader
            .current()
            .map_err(replication_error)?
            .ok_or_else(|| {
                Error::IncompatibleFormat("managed replica has no current generation".into())
            })?;
        let generation_name = current
            .manifest
            .generation_name()
            .map_err(replication_error)?;
        let verifier = EngineRepairSemanticVerifier::new(
            database,
            runtime,
            &current.manifest,
            repair.semantic,
        )?;
        let profile = verifier.semantic_profile().clone();
        let proof_execution_digest = certification_execution_digest(
            &current.manifest.generation_digest,
            &current.manifest.receiver_state_digest,
            &profile.profile_digest,
        );
        let semantic_memory = semantic_pool
            .reserve(semantic_bytes)
            .map_err(resource_error)?
            .into_prepaid_budget();
        let semantic_request = GenerationRepairSemanticRequest {
            candidate_root: &current.path,
            source_manifest: &current.manifest,
            execution_digest: &proof_execution_digest,
            profile: &profile,
            deadline: request.deadline,
            memory: &semantic_memory,
        };
        let semantic_receipt =
            verify_repair_semantics(&verifier, &semantic_request).map_err(replication_error)?;
        request.deadline.check().map_err(replication_error)?;
        let reopened = reader
            .current_name()
            .map_err(replication_error)?
            .ok_or_else(|| {
                corrupt_message("managed replica current disappeared during repair certification")
            })?;
        if reopened != generation_name {
            return Err(corrupt_message(
                "managed replica current changed during repair semantic certification",
            ));
        }
        drop(reader);
        let generation_io = generation_observer.seal().map_err(resource_error)?;
        if generation_io.completed_write_bytes != 0
            || generation_io.completed_unclassified_bytes != 0
            || generation_io.completed_data_bytes != generation_io.completed_read_bytes
            || generation_io.completed_read_bytes > generation_io.admitted_data_bytes
            || generation_io.failed_operations != 0
            || generation_io.cancelled_operations != 0
        {
            return Err(corrupt_message(
                "repair certification generation proof has inconsistent device I/O",
            ));
        }
        drop(generation_observer);
        drop(semantic_memory);
        drop(semantic_pool);
        drop(generation_runtime);
        let operation_memory = resources.retained_memory().usage();
        if operation_memory.used != 0 {
            return Err(corrupt_message(
                "repair certification retained memory was not fully released",
            ));
        }
        let resource_receipt = certification_resource_receipt(
            request.generation_io_limits,
            resolved.receipt(),
            generation_io,
            &semantic_receipt,
            operation_memory.limit,
            operation_memory.peak,
        )?;
        Ok(ManagedReplicaRepairSemanticCertificationReceipt {
            format_version: CERTIFICATION_FORMAT_VERSION,
            generation_name,
            generation_digest: current.manifest.generation_digest,
            receiver_state_digest: current.manifest.receiver_state_digest,
            semantic_profile_digest: profile.profile_digest,
            proof_execution_digest,
            semantic_receipt,
            resources: resource_receipt,
        })
    }
}

fn certification_resource_receipt(
    generation_limits: DeviceIoOperationLimits,
    generation_resolver: DeviceIdentityResolutionReceipt,
    generation_io: DeviceIoOperationReceipt,
    semantic: &GenerationRepairSemanticReceipt,
    operation_memory_limit_bytes: usize,
    operation_memory_peak_bytes: usize,
) -> Result<ManagedReplicaRepairSemanticCertificationResourceReceipt> {
    let generation_resolver = generation_resolver.validate()?;
    if generation_io.bootstrap_metadata_operations != generation_resolver.metadata_operations {
        return Err(corrupt_message(
            "repair certification resolver and operation receipts differ",
        ));
    }
    let total_logical_read_bytes = generation_io
        .admitted_data_bytes
        .checked_add(semantic.logical_read_bytes)
        .ok_or_else(|| corrupt_message("repair certification logical read receipt overflows"))?;
    let total_backend_read_bytes = generation_io
        .completed_read_bytes
        .checked_add(semantic.backend_read_bytes)
        .ok_or_else(|| corrupt_message("repair certification backend read receipt overflows"))?;
    let total_metadata_operations = generation_io
        .metadata_operations
        .checked_add(semantic.metadata_operations)
        .ok_or_else(|| corrupt_message("repair certification metadata receipt overflows"))?;
    let total_bootstrap_metadata_operations = generation_io
        .bootstrap_metadata_operations
        .checked_add(semantic.bootstrap_metadata_operations)
        .ok_or_else(|| {
            corrupt_message("repair certification bootstrap metadata receipt overflows")
        })?;
    let resolver_bootstrap_complete =
        generation_resolver.complete && semantic.resolver_bootstrap_complete;
    Ok(ManagedReplicaRepairSemanticCertificationResourceReceipt {
        format_version: CERTIFICATION_RESOURCE_FORMAT_VERSION,
        generation_maximum_admitted_data_bytes: generation_limits.maximum_admitted_data_bytes,
        generation_maximum_metadata_operations: generation_limits.maximum_metadata_operations,
        generation_resolver,
        generation_io,
        total_logical_read_bytes,
        total_backend_read_bytes,
        total_metadata_operations,
        total_bootstrap_metadata_operations,
        resolver_bootstrap_complete,
        operation_memory_limit_bytes,
        operation_memory_peak_bytes,
    })
}

fn certification_execution_digest(
    generation: &Digest,
    receiver: &Digest,
    profile: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CERTIFICATION_EXECUTION_DOMAIN);
    for digest in [generation, receiver, profile] {
        update_bytes(&mut hasher, digest.algorithm.as_bytes());
        update_bytes(&mut hasher, digest.value.as_bytes());
    }
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, path::PathBuf, time::Duration};

    use cognivium_replication_api::{LineageId, SourceId};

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
                let path = entry.unwrap().path();
                let relative = path.strip_prefix(root).unwrap().to_path_buf();
                let kind = fs::symlink_metadata(&path).unwrap().file_type();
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

    #[test]
    fn certification_execution_identity_is_domain_separated_and_stable() {
        let generation = Digest::blake3(b"generation");
        let receiver = Digest::blake3(b"receiver");
        let profile = Digest::blake3(b"profile");
        let digest = certification_execution_digest(&generation, &receiver, &profile);
        assert_eq!(
            digest.value,
            "57a86195dc634ad84d83b4608404e9f352279faafb377de0823541e22902e3bf"
        );
        assert_ne!(
            digest,
            certification_execution_digest(&receiver, &generation, &profile)
        );
    }

    #[test]
    fn current_generation_certification_is_repeatable_and_read_only() {
        let source_root = persistent_directory();
        let backup_parent = persistent_directory();
        let backup = backup_parent.path().join("repair-certification-backup");
        let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
        source
            .ingest(
                "repair-certification",
                "seed",
                super::super::super::tests::input(),
            )
            .unwrap();
        source.backup(&backup).unwrap();
        drop(source);

        let replica_parent = persistent_directory();
        let replica_root = replica_parent.path().join("repair-certification-replica");
        let mut database = DatabaseConfig::new(&replica_root);
        database.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let seeded = Database::initialize_managed_replica(
            database.clone(),
            ManagedReplicaSeedRequest {
                backup_directory: backup,
                lineage_id: LineageId::parse("repair-certification-lineage").unwrap(),
                source_id: SourceId::parse("repair-certification-source").unwrap(),
                term: 1,
            },
        )
        .unwrap();
        let repair = ManagedReplicaRepairConfig::for_database(&database).unwrap();
        let before = snapshot(&replica_root);
        let certify_with = |generation_io_limits| {
            Database::certify_managed_replica_repair_semantics(
                database.clone(),
                ManagedReplicaRepairSemanticCertificationRequest {
                    config: repair,
                    generation_io_limits,
                    deadline: Deadline::after(Duration::from_secs(120)),
                },
            )
        };
        let first = certify_with(repair.semantic.io_limits).unwrap();
        let second = certify_with(repair.semantic.io_limits).unwrap();
        assert_eq!(first.format_version, CERTIFICATION_FORMAT_VERSION);
        assert_eq!(first.generation_name, seeded.generation_name);
        assert_eq!(first.generation_digest, second.generation_digest);
        assert_eq!(first.receiver_state_digest, second.receiver_state_digest);
        assert_eq!(
            first.semantic_profile_digest,
            second.semantic_profile_digest
        );
        assert_eq!(first.proof_execution_digest, second.proof_execution_digest);
        assert_eq!(
            first.semantic_receipt.authority_digest,
            second.semantic_receipt.authority_digest
        );
        assert!(first.semantic_receipt.backend_read_bytes > 0);
        assert!(first.semantic_receipt.metadata_operations > 0);
        assert_eq!(first.semantic_receipt.bootstrap_metadata_operations, 1);
        assert!(first.resources.generation_io.completed_read_bytes > 0);
        assert!(first.resources.generation_io.metadata_operations > 0);
        assert_eq!(
            first.resources.generation_io.bootstrap_metadata_operations,
            1
        );
        assert_eq!(first.resources.generation_resolver.metadata_operations, 1);
        assert!(first.resources.generation_resolver.complete);
        assert_eq!(first.resources.total_bootstrap_metadata_operations, 2);
        assert!(first.resources.resolver_bootstrap_complete);
        assert_eq!(first.resources.generation_io.completed_write_bytes, 0);
        assert_eq!(
            first.resources.generation_io.completed_unclassified_bytes,
            0
        );
        assert_eq!(first.resources.generation_io.failed_operations, 0);
        assert_eq!(first.resources.generation_io.cancelled_operations, 0);
        assert!(
            first.resources.total_backend_read_bytes >= first.semantic_receipt.backend_read_bytes
        );
        assert_eq!(
            first.resources.operation_memory_limit_bytes,
            repair.operation_memory_hard_bytes
        );
        assert!(first.resources.operation_memory_peak_bytes > 0);
        assert!(
            first.resources.operation_memory_peak_bytes
                <= first.resources.operation_memory_limit_bytes
        );

        let data_one_short = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: first
                .resources
                .generation_io
                .admitted_data_bytes
                .checked_sub(1)
                .filter(|bytes| *bytes != 0)
                .unwrap(),
            maximum_metadata_operations: repair.semantic.io_limits.maximum_metadata_operations,
        };
        assert!(matches!(
            certify_with(data_one_short),
            Err(Error::Backpressure { code, .. }) if code == "IO_OPERATION_LIMIT"
        ));
        let metadata_one_short = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: repair.semantic.io_limits.maximum_admitted_data_bytes,
            maximum_metadata_operations: first
                .resources
                .generation_io
                .metadata_operations
                .checked_sub(1)
                .filter(|operations| *operations != 0)
                .unwrap(),
        };
        assert!(matches!(
            certify_with(metadata_one_short),
            Err(Error::Backpressure { code, .. }) if code == "IO_OPERATION_LIMIT"
        ));

        let mut underfunded = repair;
        underfunded.operation_memory_hard_bytes -= 1;
        assert!(matches!(
            Database::certify_managed_replica_repair_semantics(
                database,
                ManagedReplicaRepairSemanticCertificationRequest {
                    config: underfunded,
                    generation_io_limits: repair.semantic.io_limits,
                    deadline: Deadline::after(Duration::from_secs(120)),
                },
            ),
            Err(Error::InvalidInput(message)) if message.contains("observer")
        ));
        assert_eq!(snapshot(&replica_root), before);
    }
}
