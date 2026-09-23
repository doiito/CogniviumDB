use cognivium_common::{Deadline, Digest};
use cognivium_replication_local::{
    GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest, verify_repair_semantics,
};
use cognivium_resource_governor::ResourceGovernor;
use serde::Serialize;

use super::install::ManagedGenerationRuntime;
use super::*;

const CERTIFICATION_FORMAT_VERSION: u16 = 1;
const CERTIFICATION_EXECUTION_DOMAIN: &[u8] =
    b"cognivium-managed-repair-semantic-certification-v1\0";

#[derive(Debug, Clone, Copy)]
pub struct ManagedReplicaRepairSemanticCertificationRequest {
    pub config: ManagedReplicaRepairConfig,
    pub deadline: Deadline,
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
        let repair = request.config.validate(&database)?;
        let semantic_bytes = usize::try_from(repair.semantic.limits.maximum_resident_bytes)
            .map_err(|_| {
                Error::InvalidInput("repair semantic memory exceeds address space".into())
            })?;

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
        let semantic_pool = resources
            .memory_pool(semantic_bytes)
            .map_err(resource_error)?;
        let reader = generation_runtime.open_verification_reader(
            &managed_root,
            root_io,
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
        Ok(ManagedReplicaRepairSemanticCertificationReceipt {
            format_version: CERTIFICATION_FORMAT_VERSION,
            generation_name,
            generation_digest: current.manifest.generation_digest,
            receiver_state_digest: current.manifest.receiver_state_digest,
            semantic_profile_digest: profile.profile_digest,
            proof_execution_digest,
            semantic_receipt,
        })
    }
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
        let certify = || {
            Database::certify_managed_replica_repair_semantics(
                database.clone(),
                ManagedReplicaRepairSemanticCertificationRequest {
                    config: repair,
                    deadline: Deadline::after(Duration::from_secs(120)),
                },
            )
            .unwrap()
        };
        let first = certify();
        let second = certify();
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
        assert_eq!(snapshot(&replica_root), before);
    }
}
