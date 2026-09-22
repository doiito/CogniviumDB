use std::path::Path;

use cognivium_replication_local::{GenerationBuildFile, ReplicaGenerationManifest};
use cognivium_resource_governor::DeviceIoGovernor;

use crate::error::{Error, Result};

use super::super::*;
use super::generation::freeze_generation_member;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FrozenGenerationFiles {
    pub(super) commit_seq: u64,
    pub(super) files: Vec<GenerationBuildFile>,
}

/// Freezes exactly the provider-authoritative database members without reading
/// payload bytes. Directory discovery is deliberately absent; publication
/// later rejects any unlisted member as corruption.
pub(super) fn freeze_generation_files(
    database: &Database,
    expected_head: u64,
    governor: &DeviceIoGovernor,
) -> Result<FrozenGenerationFiles> {
    database.with_physical_backup_plan(|physical| {
        if physical.commit_seq != expected_head || physical.wal_snapshot.head != expected_head {
            return Err(corrupt_message(
                "replica physical view head differs from the installed receiver",
            ));
        }
        let capacity = physical
            .plan
            .sources()
            .len()
            .checked_add(2)
            .ok_or_else(|| Error::InvalidInput("replica generation file count overflows".into()))?;
        let mut files = Vec::new();
        files
            .try_reserve_exact(capacity)
            .map_err(|_| Error::Backpressure {
                code: "MEMORY_ALLOCATION_FAILED".into(),
                message: "replica generation inventory allocation failed".into(),
            })?;
        for (relative, source) in physical.plan.sources() {
            let expected_path = database.config.data_dir.join(relative);
            if source.source != expected_path {
                return Err(corrupt_message(
                    "replica physical source path differs from its database member",
                ));
            }
            files.push(freeze_generation_member(
                &source.source,
                format!("database/{relative}"),
                Some(source.bytes),
                source.expected_digest.clone(),
                governor,
            )?);
        }
        add_fixed_private_member(
            &mut files,
            &database.config.data_dir,
            cognivium_backup_local::MANIFEST,
            governor,
        )?;
        add_fixed_private_member(&mut files, &database.config.data_dir, "LOCK", governor)?;
        files.sort_unstable_by(|left, right| left.relative_path().cmp(right.relative_path()));
        Ok(FrozenGenerationFiles {
            commit_seq: physical.commit_seq,
            files,
        })
    })
}

/// Binds the provider-authoritative inventory to the generation's signed
/// member list. Payload bytes are not read here: generation proof authenticates
/// them, while Engine supplies the independently enumerated physical set.
pub(super) fn bind_generation_database_inventory(
    manifest: &ReplicaGenerationManifest,
    frozen: &FrozenGenerationFiles,
) -> Result<()> {
    manifest.validate().map_err(replication_error)?;
    if manifest.receiver.installed_head != frozen.commit_seq {
        return Err(corrupt_message(
            "replica physical inventory head differs from generation manifest",
        ));
    }
    let mut expected = manifest
        .files
        .iter()
        .filter(|file| file.relative_path.starts_with("database/"));
    let mut previous = None;
    for actual in &frozen.files {
        let path = actual.relative_path();
        if !path.starts_with("database/") || previous.is_some_and(|prior| prior >= path) {
            return Err(corrupt_message(
                "replica physical inventory contains an invalid or duplicate member",
            ));
        }
        let Some(file) = expected.next() else {
            return Err(corrupt_message(
                "replica physical inventory contains a member absent from generation manifest",
            ));
        };
        if file.relative_path != path || file.bytes != actual.bytes() {
            return Err(corrupt_message(
                "replica physical inventory differs from generation manifest",
            ));
        }
        if actual
            .expected_digest()
            .is_some_and(|digest| digest != &file.digest)
        {
            return Err(corrupt_message(
                "replica physical provider digest differs from generation manifest",
            ));
        }
        previous = Some(path);
    }
    if expected.next().is_some() {
        return Err(corrupt_message(
            "replica generation manifest contains a member absent from physical inventory",
        ));
    }
    Ok(())
}

pub(in crate::engine::replication) fn verify_generation_database_inventory(
    database: &Database,
    manifest: &ReplicaGenerationManifest,
) -> Result<()> {
    let frozen = freeze_generation_files(
        database,
        manifest.receiver.installed_head,
        database.resource_governor.device_io(),
    )?;
    bind_generation_database_inventory(manifest, &frozen)
}

fn add_fixed_private_member(
    files: &mut Vec<GenerationBuildFile>,
    database_dir: &Path,
    relative: &str,
    governor: &DeviceIoGovernor,
) -> Result<()> {
    files.push(freeze_generation_member(
        &database_dir.join(relative),
        format!("database/{relative}"),
        None,
        None,
        governor,
    )?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use cognivium_common::{Digest, stream_io::FileIntegrity};
    use cognivium_replication_api::{
        LineageId, ReplicationReceiverState, ReplicationSeed, SourceId,
    };
    use cognivium_replication_local::{GenerationFile, RECEIVER_CONTROL_PATH};

    use super::*;

    fn fixture() -> (ReplicaGenerationManifest, FrozenGenerationFiles) {
        let receiver = ReplicationReceiverState::from_seed(ReplicationSeed {
            lineage_id: LineageId::parse("physical-inventory-lineage").unwrap(),
            source_id: SourceId::parse("physical-inventory-source").unwrap(),
            term: 1,
            base_commit_seq: 7,
            backup_manifest_digest: Digest::blake3(b"backup-manifest"),
        })
        .unwrap();
        let members = [
            ("database/FORMAT", b"format".as_slice()),
            ("database/wal/MANIFEST.json", b"wal".as_slice()),
        ];
        let mut files = vec![
            GenerationFile::new(
                RECEIVER_CONTROL_PATH,
                FileIntegrity {
                    bytes: 8,
                    digest: Digest::blake3(b"receiver"),
                },
            )
            .unwrap(),
        ];
        let mut frozen = Vec::new();
        for (path, payload) in members {
            let digest = Digest::blake3(payload);
            files.push(
                GenerationFile::new(
                    path,
                    FileIntegrity {
                        bytes: payload.len() as u64,
                        digest: digest.clone(),
                    },
                )
                .unwrap(),
            );
            frozen
                .push(GenerationBuildFile::new(path, payload.len() as u64, Some(digest)).unwrap());
        }
        let manifest = ReplicaGenerationManifest::new(None, receiver, files).unwrap();
        (
            manifest,
            FrozenGenerationFiles {
                commit_seq: 7,
                files: frozen,
            },
        )
    }

    #[test]
    fn physical_inventory_binding_requires_exact_database_members() {
        let (manifest, frozen) = fixture();
        bind_generation_database_inventory(&manifest, &frozen).unwrap();

        let mut missing = frozen.clone();
        missing.files.pop();
        assert!(bind_generation_database_inventory(&manifest, &missing).is_err());

        let mut extra = frozen.clone();
        extra
            .files
            .push(GenerationBuildFile::new("database/z", 0, None).unwrap());
        assert!(bind_generation_database_inventory(&manifest, &extra).is_err());

        let mut wrong_length = frozen.clone();
        wrong_length.files[0] = GenerationBuildFile::new("database/FORMAT", 7, None).unwrap();
        assert!(bind_generation_database_inventory(&manifest, &wrong_length).is_err());

        let mut wrong_digest = frozen.clone();
        wrong_digest.files[0] = GenerationBuildFile::new(
            "database/FORMAT",
            6,
            Some(Digest::blake3(b"another format")),
        )
        .unwrap();
        assert!(bind_generation_database_inventory(&manifest, &wrong_digest).is_err());

        let mut wrong_head = frozen.clone();
        wrong_head.commit_seq += 1;
        assert!(bind_generation_database_inventory(&manifest, &wrong_head).is_err());

        let mut duplicate = frozen.clone();
        duplicate.files.insert(0, duplicate.files[0].clone());
        assert!(bind_generation_database_inventory(&manifest, &duplicate).is_err());

        let mut unsorted = frozen.clone();
        unsorted.files.swap(0, 1);
        assert!(bind_generation_database_inventory(&manifest, &unsorted).is_err());
    }
}
