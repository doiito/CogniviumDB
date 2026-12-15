//! Migration stays inside authenticated, root-locked, recovery-pending startup.
use cognivium_external_sort::ScratchEncryption;

use super::super::encrypted_history::EncryptedRecordSource;
use super::super::encrypted_replay::ReviewDirectoryReplay;
use super::*;
use crate::engine::authority;
use crate::engine::projection_migration::{ProjectionMigrationRuntime, SCRATCH_DIRECTORY};

pub(super) fn finish_startup(
    config: &DatabaseConfig,
    resources: &EncryptedBootstrapResources,
    replay: &EncryptedReplayResources<'_>,
    source: &impl EncryptedRecordSource,
    storage: &LocalStorage,
    directory: Option<ReviewDirectoryReplay>,
) -> Result<()> {
    let deadline = directory.as_ref().map_or_else(
        || {
            Deadline::after(std::time::Duration::from_millis(
                config.projection_migration.startup_deadline_millis,
            ))
        },
        |directory| directory.deadline,
    );
    crate::engine::verification::check_deadline(Some(deadline))?;
    let exists = super::super::io::metadata(&resources.governor, IoContext::maintenance(), || {
        match fs::symlink_metadata(config.data_dir.join(SCRATCH_DIRECTORY)) {
            Ok(metadata) if metadata.file_type().is_dir() => Ok(true),
            Ok(_) => Err(std::io::Error::other(
                "projection scratch is not a real directory",
            )),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    })?;
    if directory.is_none() && !exists {
        return Ok(());
    }
    storage
        .require_encrypted_writable_replay_pending()
        .map_err(storage_error)?;
    let runtime = ProjectionMigrationRuntime::open_with_memory(
        &config.data_dir,
        &config.projection_migration,
        &resources.governor,
        replay.projection_memory.clone(),
        replay.page_codecs.clone(),
    )?;
    crate::engine::verification::check_deadline(Some(deadline))?;
    let Some(directory) = directory else {
        return Ok(());
    };
    if !authority::review_directory_needs_backfill(storage, directory.source.head(), deadline)? {
        return Ok(());
    }
    let generation = storage
        .encrypted_history_target_generation(CommitSeq(directory.source.head()))
        .map_err(storage_error)?;
    let encryption = ScratchEncryption::new(
        resources.provider.clone(),
        &resources.root.active_key_id,
        resources.root.database_id,
        resources.root.security_domain,
        generation,
    )
    .map_err(crate::engine::integration_corruption)?;
    let mut visit = |visitor: &mut dyn FnMut(crate::model::DurableRecord) -> Result<()>| {
        let head = source.visit_decoded(visitor)?;
        if head != directory.source.head() {
            return Err(Error::Corruption {
                offset: 0,
                reason: "authenticated directory migration source head changed".into(),
            });
        }
        Ok(())
    };
    authority::backfill_encrypted_review_directory(
        storage,
        &runtime,
        &directory.shape,
        directory.source,
        &mut visit,
        deadline,
        encryption,
    )
}
