use std::path::Path;

use cognivium_replication_local::GenerationBuildFile;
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
        Ok(FrozenGenerationFiles {
            commit_seq: physical.commit_seq,
            files,
        })
    })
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
