use std::{collections::BTreeSet, path::PathBuf};

use cognivium_common::{Result, stream_io::FileIntegrity};
use cognivium_resource_governor::{filesystem_capacity, stream_io::metadata_result_operation};

use crate::{DATABASE_PREFIX, capacity, corrupt, error, io};

use super::{GenerationStaging, InstalledGeneration, LocalGenerationStore};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationCloneReceipt {
    pub files: u64,
    pub bytes: u64,
    pub directories: u64,
    pub growth_reserve_bytes: u64,
}

#[derive(Debug)]
struct ClonePlan {
    members: Vec<(PathBuf, FileIntegrity)>,
    directories: BTreeSet<PathBuf>,
    total_bytes: u64,
}

#[derive(Debug)]
struct CloneAdmission {
    plan: ClonePlan,
    available_bytes: u64,
    requested_bytes: u64,
}

impl LocalGenerationStore {
    /// Admits all clone and configured growth capacity before creating a
    /// private staging namespace.
    pub fn begin_clone_staging(
        &self,
        source: &InstalledGeneration,
        growth_reserve_bytes: u64,
    ) -> Result<GenerationStaging> {
        let admission = self.clone_admission(source, growth_reserve_bytes)?;
        let capacity = self.governor.reserve_capacity(
            admission.available_bytes,
            admission.requested_bytes,
            self.config.capacity_emergency_reserve_bytes,
        )?;
        let mut staging = self.begin_staging_with_capacity(Some(capacity))?;
        staging.clone_source_digest = Some(source.manifest.generation_digest.clone());
        staging.clone_growth_reserve_bytes = Some(growth_reserve_bytes);
        Ok(staging)
    }

    /// Copy the verified current database into a private staging capability.
    /// The method is intentionally sequential for HDD locality.
    pub fn clone_current_database(
        &self,
        staging: &mut GenerationStaging,
        source: &InstalledGeneration,
    ) -> Result<GenerationCloneReceipt> {
        self.clone_current_database_with_growth(staging, source, 0)
    }

    /// Clones the current database while holding additional physical capacity
    /// for WAL, recovery and derived-file growth through generation publish.
    pub fn clone_current_database_with_growth(
        &self,
        staging: &mut GenerationStaging,
        source: &InstalledGeneration,
        growth_reserve_bytes: u64,
    ) -> Result<GenerationCloneReceipt> {
        self.require_healthy()?;
        staging.require_owner(&self.staging)?;
        if io::path_exists(&staging.database, &self.governor, self.context)? {
            return Err(error(
                "REPLICA_STAGING_STATE",
                "replica staging database has already been created",
            ));
        }
        let preadmitted = staging.clone_source_digest.as_ref()
            == Some(&source.manifest.generation_digest)
            && staging.clone_growth_reserve_bytes == Some(growth_reserve_bytes)
            && source.path.parent() == Some(self.generations.as_path());
        let plan = if staging._capacity.is_some() {
            if !preadmitted {
                return Err(error(
                    "REPLICA_STAGING_STATE",
                    "replica staging capacity belongs to another clone plan",
                ));
            }
            clone_plan(source)?
        } else {
            let admission = self.clone_admission(source, growth_reserve_bytes)?;
            staging._capacity = Some(self.governor.reserve_capacity(
                admission.available_bytes,
                admission.requested_bytes,
                self.config.capacity_emergency_reserve_bytes,
            )?);
            staging.clone_source_digest = Some(source.manifest.generation_digest.clone());
            staging.clone_growth_reserve_bytes = Some(growth_reserve_bytes);
            admission.plan
        };

        for directory in &plan.directories {
            io::create_directory(&staging.path.join(directory), &self.governor, self.context)?;
        }
        for (relative, integrity) in &plan.members {
            io::copy_file_exact(
                &source.path.join(relative),
                &staging.path.join(relative),
                integrity,
                &self.governor,
                self.context,
            )?;
        }
        for directory in plan.directories.iter().rev() {
            io::sync_directory(&staging.path.join(directory), &self.governor, self.context)?;
        }
        io::sync_directory(&staging.path, &self.governor, self.context)?;
        Ok(GenerationCloneReceipt {
            files: u64::try_from(plan.members.len()).map_err(|_| {
                error(
                    "REPLICATION_CAPACITY_LIMIT",
                    "replica clone file count exceeds u64",
                )
            })?,
            bytes: plan.total_bytes,
            directories: u64::try_from(plan.directories.len()).map_err(|_| {
                error(
                    "REPLICATION_CAPACITY_LIMIT",
                    "replica clone directory count exceeds u64",
                )
            })?,
            growth_reserve_bytes,
        })
    }

    fn clone_admission(
        &self,
        source: &InstalledGeneration,
        growth_reserve_bytes: u64,
    ) -> Result<CloneAdmission> {
        self.require_healthy()?;
        let current = self
            .current()?
            .ok_or_else(|| error("REPLICA_NOT_INITIALIZED", "replica current is absent"))?;
        if current != *source || source.path.parent() != Some(self.generations.as_path()) {
            return Err(error(
                "REPLICA_GENERATION_CONFLICT",
                "replica clone source is not the verified current generation",
            ));
        }
        let plan = clone_plan(source)?;
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.staging)
        })?;
        let directory_count = plan.directories.len().checked_add(1).ok_or_else(|| {
            error(
                "REPLICATION_CAPACITY_LIMIT",
                "replica clone directory count overflows",
            )
        })?;
        let requested_bytes = capacity::generation_clone_with_growth_upper_bound(
            plan.members.iter().map(|(_, integrity)| integrity.bytes),
            directory_count,
            growth_reserve_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        Ok(CloneAdmission {
            plan,
            available_bytes: filesystem.available_bytes,
            requested_bytes,
        })
    }
}

fn clone_plan(source: &InstalledGeneration) -> Result<ClonePlan> {
    let mut members = Vec::new();
    let mut directories = BTreeSet::new();
    let mut total_bytes = 0_u64;
    for file in &source.manifest.files {
        if !file.relative_path.starts_with(DATABASE_PREFIX) {
            continue;
        }
        let relative = PathBuf::from(&file.relative_path);
        let parent = relative
            .parent()
            .ok_or_else(|| corrupt("replica database member has no parent"))?;
        let mut cursor = Some(parent);
        while let Some(directory) = cursor {
            if directory.as_os_str().is_empty() {
                break;
            }
            directories.insert(directory.to_path_buf());
            cursor = directory.parent();
        }
        total_bytes = total_bytes
            .checked_add(file.bytes)
            .ok_or_else(|| error("REPLICATION_CAPACITY_LIMIT", "replica clone bytes overflow"))?;
        members.push((
            relative,
            FileIntegrity {
                bytes: file.bytes,
                digest: file.digest.clone(),
            },
        ));
    }
    if members.is_empty() || !directories.contains(&PathBuf::from("database")) {
        return Err(corrupt("replica generation has no database files"));
    }
    Ok(ClonePlan {
        members,
        directories,
        total_bytes,
    })
}
