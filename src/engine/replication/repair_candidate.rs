use std::path::Path;

use cognivium_common::{Deadline, SharedMemoryBudget, stream_io::FileIntegrity};
use cognivium_replication_local::{
    LocalReceiverControl, RECEIVER_CONTROL_PATH, ReplicaGenerationManifest,
    verify_repair_candidate_namespace,
};
use cognivium_resource_governor::{
    DeviceIoOperationLimits, DeviceIoOperationReceipt, ResourceGovernor,
};

use crate::DeviceIdentityResolutionReceipt;

use super::install::verify_generation_database_inventory;
use super::repair_authority::prove_repair_authority;
use super::repair_query_oracle::verify_repair_query_oracle;
use super::*;

/// A bounded read-only Engine proof for one candidate, not a final repair
/// semantic receipt. Resolver bootstrap and operation-bound metadata are
/// represented in `governed_io`; unrelated process metadata is out of scope.
#[derive(Debug)]
pub struct RepairCandidateCoreProof {
    pub receiver_integrity: FileIntegrity,
    pub verification: VerificationReport,
    pub query_oracle: RepairQueryOracleProof,
    pub authority: RepairAuthorityProof,
    pub resolver: DeviceIdentityResolutionReceipt,
    pub governed_io: DeviceIoOperationReceipt,
}

#[derive(Debug)]
pub struct RepairCandidateCoreRequest<'a> {
    pub config: &'a DatabaseConfig,
    pub runtime: &'a DatabaseRuntime,
    pub candidate_root: &'a Path,
    pub source_manifest: &'a ReplicaGenerationManifest,
    pub parent_memory: &'a SharedMemoryBudget,
    pub io_limits: DeviceIoOperationLimits,
    pub query_limits: RepairQueryOracleLimits,
    pub deadline: Deadline,
}

impl Database {
    /// Proves receiver state, Engine integrity and provider-authoritative
    /// database membership under one prepaid memory and governed read scope.
    /// The caller must separately validate the repair-control subtree and
    /// publication state; this does not itself authorize repair publication.
    pub fn verify_repair_candidate_core(
        request: RepairCandidateCoreRequest<'_>,
    ) -> Result<RepairCandidateCoreProof> {
        let RepairCandidateCoreRequest {
            config: input_config,
            runtime: input_runtime,
            candidate_root,
            source_manifest,
            parent_memory,
            io_limits,
            query_limits,
            deadline,
        } = request;
        let mut config = input_config.clone();
        let runtime = input_runtime.clone();
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "repair candidate core proof requires ReadOnlyReplica access mode".into(),
            ));
        }
        if parent_memory.prepaid_capacity() != Some(parent_memory.usage().limit) {
            return Err(Error::InvalidInput(
                "repair candidate core proof requires fully prepaid memory".into(),
            ));
        }
        deadline.check().map_err(replication_error)?;
        source_manifest.validate().map_err(replication_error)?;
        let receiver_member = source_manifest
            .files
            .iter()
            .find(|member| member.relative_path == RECEIVER_CONTROL_PATH)
            .ok_or_else(|| corrupt_message("repair generation receiver member is absent"))?;

        let resolved = runtime.resolve_operation_device(
            candidate_root,
            &config.resources.io,
            io_limits,
            deadline,
        )?;
        let (observed_io, observer) = resolved
            .governor()
            .observe_read_operation_with_bootstrap_metadata(
                parent_memory,
                io_limits,
                deadline,
                resolved.receipt().metadata_operations,
            )
            .map_err(resource_error)?;
        let scoped_runtime = runtime.with_resolved_operation_device(
            resolved.identity().clone(),
            &config.resources.io,
            observed_io.clone(),
        )?;
        verify_repair_candidate_namespace(
            candidate_root,
            source_manifest,
            &observed_io,
            config.replication,
        )
        .map_err(replication_error)?;
        let receiver_integrity = LocalReceiverControl::verify_immutable_state(
            candidate_root,
            &observed_io,
            config.replication,
            &source_manifest.receiver,
        )
        .map_err(replication_error)?;
        if receiver_member.bytes != receiver_integrity.bytes
            || receiver_member.digest != receiver_integrity.digest
        {
            return Err(corrupt_message(
                "repair candidate receiver bytes differ from generation manifest",
            ));
        }
        deadline.check().map_err(replication_error)?;

        config.data_dir = candidate_root.join("database");
        let resources = ResourceGovernor::with_device_io_and_parent_memory(
            config.resources.clone(),
            observed_io.clone(),
            parent_memory,
        )
        .map_err(resource_error)?;
        let database = Database::open_inner(
            config,
            scoped_runtime,
            DatabaseLockMode::ExistingReadOnly,
            None,
            Some(resources),
        )?;
        deadline.check().map_err(replication_error)?;
        let verification = database.verify_with_deadline(deadline)?;
        if !verification.valid || verification.commit_seq != source_manifest.receiver.installed_head
        {
            return Err(corrupt_message(
                "repair candidate Engine head differs from receiver authority",
            ));
        }
        verify_generation_database_inventory(&database, source_manifest)?;
        let query_oracle = verify_repair_query_oracle(&database, query_limits, deadline)?;
        let authority =
            prove_repair_authority(source_manifest, &verification, &query_oracle, deadline)?;
        deadline.check().map_err(replication_error)?;
        drop(database);
        drop(observed_io);
        let governed_io = observer.seal().map_err(resource_error)?;
        let resolver = resolved.receipt().validate()?;
        if governed_io.bootstrap_metadata_operations != resolver.metadata_operations {
            return Err(corrupt_message(
                "repair candidate resolver and operation receipts differ",
            ));
        }
        Ok(RepairCandidateCoreProof {
            receiver_integrity,
            verification,
            query_oracle,
            authority,
            resolver,
            governed_io,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, path::PathBuf, time::Duration};

    use cognivium_common::{Digest, stream_io::FileIntegrity};
    use cognivium_replication_api::{
        LineageId, ReplicationReceiverState, ReplicationSeed, SourceId,
    };
    use cognivium_replication_local::GenerationFile;

    use super::*;

    fn persistent_directory() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap()
    }

    fn namespace_bytes(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn visit(root: &Path, directory: &Path, found: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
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

    fn limits() -> DeviceIoOperationLimits {
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1024 * 1024 * 1024,
            maximum_metadata_operations: 1_000_000,
        }
    }

    fn verify(
        config: DatabaseConfig,
        candidate: &Path,
        manifest: &ReplicaGenerationManifest,
        memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
    ) -> Result<RepairCandidateCoreProof> {
        verify_with_query_limits(config, candidate, manifest, memory, limits, query_limits())
    }

    fn query_limits() -> RepairQueryOracleLimits {
        RepairQueryOracleLimits {
            maximum_index_candidates: 64,
            maximum_index_io_bytes: 64 * 1024 * 1024,
            maximum_witness_bytes: 1024 * 1024,
        }
    }

    fn verify_with_query_limits(
        config: DatabaseConfig,
        candidate: &Path,
        manifest: &ReplicaGenerationManifest,
        memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        query_limits: RepairQueryOracleLimits,
    ) -> Result<RepairCandidateCoreProof> {
        Database::verify_repair_candidate_core(RepairCandidateCoreRequest {
            config: &config,
            runtime: &DatabaseRuntime::default(),
            candidate_root: candidate,
            source_manifest: manifest,
            parent_memory: memory,
            io_limits: limits,
            query_limits,
            deadline: Deadline::after(Duration::from_secs(120)),
        })
    }

    #[test]
    fn real_seed_candidate_core_proof_is_readonly_and_rejects_namespace_damage() {
        let source_dir = persistent_directory();
        let backup_parent = persistent_directory();
        let backup = backup_parent.path().join("repair-core-backup");
        let source = Database::open(DatabaseConfig::new(source_dir.path())).unwrap();
        source
            .ingest("repair-core", "seed", super::super::super::tests::input())
            .unwrap();
        source
            .upsert_resource(
                "repair-core",
                "resource-seed",
                &ResourceWriteRequest {
                    id: Some("repair-core-resource".into()),
                    payload: ResourcePayload::Resource {
                        iri: "urn:repair-core".into(),
                        types: vec![],
                        scope: "test".into(),
                    },
                    attributes: BTreeMap::new(),
                    expected_version: None,
                },
            )
            .unwrap();
        source.backup(&backup).unwrap();
        drop(source);

        let replica_parent = persistent_directory();
        let replica_root = replica_parent.path().join("repair-core-replica");
        let mut config = DatabaseConfig::new(&replica_root);
        config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let seeded = Database::initialize_managed_replica(
            config.clone(),
            ManagedReplicaSeedRequest {
                backup_directory: backup,
                lineage_id: LineageId::parse("repair-core-lineage").unwrap(),
                source_id: SourceId::parse("repair-core-source").unwrap(),
                term: 1,
            },
        )
        .unwrap();
        let candidate = replica_root
            .join("generations")
            .join(seeded.generation_name);
        let manifest: ReplicaGenerationManifest =
            serde_json::from_slice(&fs::read(candidate.join("GENERATION.json")).unwrap()).unwrap();
        manifest.validate().unwrap();
        let parent_limit = config.resources.retained_memory_hard_bytes + 128 * 1024 * 1024;
        let parent = SharedMemoryBudget::new(parent_limit);
        let prepaid = parent.reserve(parent_limit).unwrap().into_prepaid_budget();
        let before = namespace_bytes(&candidate);
        let proof = verify(config.clone(), &candidate, &manifest, &prepaid, limits()).unwrap();
        assert_eq!(
            proof.verification.commit_seq,
            manifest.receiver.installed_head
        );
        assert!(proof.verification.valid);
        assert_eq!(proof.query_oracle.head, proof.verification.commit_seq);
        assert_eq!(proof.query_oracle.resource_index_candidate_count, 1);
        assert_eq!(
            proof.query_oracle.resource.as_ref().unwrap().id,
            "repair-core-resource"
        );
        assert!(proof.query_oracle.claim.is_some());
        assert_eq!(
            proof.authority.database_format,
            "cogniviumdb/format-1/wal-1"
        );
        assert!(proof.authority.database_member_count > 0);
        let repeated = verify(config.clone(), &candidate, &manifest, &prepaid, limits()).unwrap();
        assert_eq!(proof.query_oracle.digest, repeated.query_oracle.digest);
        assert_eq!(proof.authority, repeated.authority);
        assert!(matches!(
            Database::verify_repair_candidate_core(RepairCandidateCoreRequest {
                config: &config,
                runtime: &DatabaseRuntime::default(),
                candidate_root: &candidate,
                source_manifest: &manifest,
                parent_memory: &prepaid,
                io_limits: limits(),
                query_limits: query_limits(),
                deadline: Deadline::after(Duration::ZERO),
            }),
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(namespace_bytes(&candidate), before);
        let receiver = manifest
            .files
            .iter()
            .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
            .unwrap();
        assert_eq!(proof.receiver_integrity.bytes, receiver.bytes);
        assert_eq!(proof.receiver_integrity.digest, receiver.digest);
        assert!(proof.governed_io.completed_read_bytes > 0);
        assert_eq!(proof.governed_io.completed_write_bytes, 0);
        assert_eq!(proof.governed_io.completed_unclassified_bytes, 0);
        assert_eq!(namespace_bytes(&candidate), before);
        let mut tiny_witness = query_limits();
        tiny_witness.maximum_witness_bytes = proof
            .query_oracle
            .resource
            .as_ref()
            .unwrap()
            .serialized_bytes
            - 1;
        assert!(
            verify_with_query_limits(
                config.clone(),
                &candidate,
                &manifest,
                &prepaid,
                limits(),
                tiny_witness,
            )
            .is_err()
        );
        assert_eq!(namespace_bytes(&candidate), before);
        let mut zero_index = query_limits();
        zero_index.maximum_index_io_bytes = 0;
        assert!(
            verify_with_query_limits(
                config.clone(),
                &candidate,
                &manifest,
                &prepaid,
                limits(),
                zero_index,
            )
            .is_err()
        );
        assert_eq!(namespace_bytes(&candidate), before);

        fs::create_dir(candidate.join("repair-control")).unwrap();
        fs::write(candidate.join("GENERATION.json.next"), b"pending").unwrap();
        assert!(verify(config.clone(), &candidate, &manifest, &prepaid, limits()).is_ok());
        fs::remove_file(candidate.join("GENERATION.json.next")).unwrap();
        fs::remove_dir(candidate.join("repair-control")).unwrap();

        let control = candidate.join(RECEIVER_CONTROL_PATH);
        let original_control = fs::read(&control).unwrap();
        let mut corrupt_control = original_control.clone();
        corrupt_control[0] ^= 1;
        fs::write(&control, &corrupt_control).unwrap();
        let damaged = namespace_bytes(&candidate);
        assert!(verify(config.clone(), &candidate, &manifest, &prepaid, limits()).is_err());
        assert_eq!(namespace_bytes(&candidate), damaged);
        fs::write(&control, &original_control).unwrap();

        let wrong_state = ReplicationReceiverState::from_seed(ReplicationSeed {
            lineage_id: LineageId::parse("repair-core-lineage").unwrap(),
            source_id: SourceId::parse("repair-core-source").unwrap(),
            term: 1,
            base_commit_seq: 3,
            backup_manifest_digest: Digest::blake3(b"other-backup"),
        })
        .unwrap();
        let wrong_control = serde_json::to_vec(&serde_json::json!({
            "format_version": 1,
            "state": wrong_state.clone(),
            "state_digest": wrong_state.canonical_digest(),
        }))
        .unwrap();
        let mut wrong_files = manifest.files.clone();
        *wrong_files
            .iter_mut()
            .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
            .unwrap() = GenerationFile::new(
            RECEIVER_CONTROL_PATH,
            FileIntegrity {
                bytes: wrong_control.len() as u64,
                digest: Digest::blake3(&wrong_control),
            },
        )
        .unwrap();
        let wrong_manifest =
            ReplicaGenerationManifest::new(None, wrong_state, wrong_files).unwrap();
        fs::write(&control, &wrong_control).unwrap();
        let wrong_head_tree = namespace_bytes(&candidate);
        let wrong_head = verify(
            config.clone(),
            &candidate,
            &wrong_manifest,
            &prepaid,
            limits(),
        )
        .unwrap_err();
        assert!(
            wrong_head.to_string().contains("Engine head differs"),
            "unexpected failure: {wrong_head:?}"
        );
        assert_eq!(namespace_bytes(&candidate), wrong_head_tree);
        fs::write(&control, &original_control).unwrap();

        let extra = candidate.join("database/EXTRA");
        fs::write(&extra, b"unexpected member").unwrap();
        let damaged = namespace_bytes(&candidate);
        assert!(verify(config.clone(), &candidate, &manifest, &prepaid, limits()).is_err());
        assert_eq!(namespace_bytes(&candidate), damaged);
        fs::remove_file(extra).unwrap();

        let format = candidate.join("database/FORMAT");
        let original_format = fs::read(&format).unwrap();
        fs::remove_file(&format).unwrap();
        let damaged = namespace_bytes(&candidate);
        assert!(verify(config.clone(), &candidate, &manifest, &prepaid, limits()).is_err());
        assert_eq!(namespace_bytes(&candidate), damaged);
        fs::write(format, original_format).unwrap();

        let tiny = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1,
            maximum_metadata_operations: 1,
        };
        let intact = namespace_bytes(&candidate);
        assert!(verify(config.clone(), &candidate, &manifest, &prepaid, tiny).is_err());
        assert_eq!(namespace_bytes(&candidate), intact);
        let mut writable = config.clone();
        writable.access_mode = DatabaseAccessMode::ReadWrite;
        assert!(verify(writable, &candidate, &manifest, &prepaid, limits()).is_err());
        assert!(verify(config, &candidate, &manifest, &parent, limits()).is_err());
        assert_eq!(namespace_bytes(&candidate), intact);
        assert_eq!(parent.usage().used, parent_limit);
        drop(prepaid);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn empty_seed_candidate_has_both_authority_empty_domain_proofs() {
        let source_dir = persistent_directory();
        let backup_parent = persistent_directory();
        let backup = backup_parent.path().join("empty-repair-backup");
        let source = Database::open(DatabaseConfig::new(source_dir.path())).unwrap();
        source.backup(&backup).unwrap();
        drop(source);

        let replica_parent = persistent_directory();
        let replica_root = replica_parent.path().join("empty-repair-replica");
        let mut config = DatabaseConfig::new(&replica_root);
        config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let seeded = Database::initialize_managed_replica(
            config.clone(),
            ManagedReplicaSeedRequest {
                backup_directory: backup,
                lineage_id: LineageId::parse("empty-repair-lineage").unwrap(),
                source_id: SourceId::parse("empty-repair-source").unwrap(),
                term: 1,
            },
        )
        .unwrap();
        let candidate = replica_root
            .join("generations")
            .join(seeded.generation_name);
        let manifest: ReplicaGenerationManifest =
            serde_json::from_slice(&fs::read(candidate.join("GENERATION.json")).unwrap()).unwrap();
        let parent_limit = config.resources.retained_memory_hard_bytes + 128 * 1024 * 1024;
        let parent = SharedMemoryBudget::new(parent_limit);
        let prepaid = parent.reserve(parent_limit).unwrap().into_prepaid_budget();
        let before = namespace_bytes(&candidate);
        let proof = verify(config, &candidate, &manifest, &prepaid, limits()).unwrap();
        assert!(proof.query_oracle.resource.is_none());
        assert!(proof.query_oracle.claim.is_none());
        assert_eq!(proof.query_oracle.resource_index_candidate_count, 0);
        assert!(proof.authority.database_member_count > 0);
        assert_eq!(proof.governed_io.completed_write_bytes, 0);
        assert_eq!(namespace_bytes(&candidate), before);
    }
}
