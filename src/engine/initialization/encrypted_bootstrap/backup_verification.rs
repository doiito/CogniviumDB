//! Independent, read-only verification of a published private encrypted backup.

use super::*;

impl EncryptedBootstrap {
    pub(super) fn verify_published_backup_target(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<BackupManifest> {
        Self::verify_published_backup_complete(config, resources, replay)
            .map(|(manifest, _, _)| manifest)
    }

    pub(super) fn verify_published_backup_restore_target(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<(
        BackupManifest,
        Option<cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt>,
    )> {
        Self::verify_published_backup_complete(config, resources, replay)
            .map(|(manifest, _, replication)| (manifest, replication))
    }

    /// Full encrypted backup authentication plus the digest of the exact
    /// published manifest bytes used as a replication seed identity.
    pub(in crate::engine) fn verify_published_backup_seed(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<(BackupManifest, cognivium_backup_local::BackupVerification)> {
        Self::verify_published_backup_complete(config, resources, replay)
            .map(|(manifest, verification, _)| (manifest, verification))
    }

    fn verify_published_backup_complete(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<(
        BackupManifest,
        cognivium_backup_local::BackupVerification,
        Option<cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt>,
    )> {
        resources.require_shared_io_domain()?;
        let (manifest, verification) = cognivium_backup_local::verify_with_manifest_and_governor(
            &config.data_dir,
            &BackupLimits::default(),
            &resources.governor,
            IoContext::bulk(),
        )
        .map_err(crate::engine::backup::backup_error)?;
        crate::engine::backup::validate_hook_trust_snapshot(&manifest, config)?;
        let replication = manifest
            .encrypted_replication
            .as_ref()
            .map(|metadata| {
                Self::verify_encrypted_replication_backup(
                    config,
                    resources,
                    metadata,
                    Some(&manifest),
                )
            })
            .transpose()?;
        Self::validate_backup_target(
            config,
            resources,
            replay,
            manifest.commit_seq,
            BackupTargetLayout::Published,
            replication.is_some(),
        )?;
        Ok((manifest, verification, replication))
    }

    pub(super) fn verify_encrypted_replication_backup(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        metadata: &EncryptedReplicationBackup,
        manifest: Option<&BackupManifest>,
    ) -> Result<cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt> {
        let hook = required_replication_hook(config, "backup")?;
        let deadline = config.encrypted_replication.owner_deadline();
        let (operation, _observer) = resources
            .governor
            .observe_operation(
                &resources.encrypted_replication_backup_memory,
                config.encrypted_replication.operation_io_limits,
                deadline,
            )
            .map_err(crate::engine::replication::replication_error)?;
        let root = config.data_dir.join(metadata.root());
        let low_level = replication_backup_resources(config, resources, &root, &operation, &hook)?;
        let receipt =
            cognivium_replication_encrypted_local::verify_source_tail_backup_with_resources(
                low_level, deadline,
            )
            .map_err(crate::engine::replication::replication_error)?;
        let mode = match metadata.mode() {
            EncryptedReplicationBackupMode::TailOnly => EncryptedSourceBackupMode::TailOnly,
            EncryptedReplicationBackupMode::RetainedInventory => {
                EncryptedSourceBackupMode::RetainedInventory
            }
        };
        if receipt.available_after() != metadata.available_after() || receipt.mode() != mode {
            return Err(Error::Corruption {
                offset: 0,
                reason:
                    "encrypted replication backup mode or floor differs from top-level manifest"
                        .into(),
            });
        }
        if let Some(manifest) = manifest {
            require_replication_manifest_files(manifest, metadata, &receipt)?;
        }
        Ok(receipt)
    }

    pub(super) fn verify_restored_encrypted_replication_backup(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        receipt: &cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt,
    ) -> Result<()> {
        let hook = required_replication_hook(config, "restore")?;
        let deadline = config.encrypted_replication.owner_deadline();
        let (operation, _observer) = resources
            .governor
            .observe_operation(
                &resources.encrypted_replication_backup_memory,
                config.encrypted_replication.operation_io_limits,
                deadline,
            )
            .map_err(crate::engine::replication::replication_error)?;
        let root = config.data_dir.join(EncryptedReplicationBackup::ROOT);
        let low_level = replication_backup_resources(config, resources, &root, &operation, &hook)?;
        cognivium_replication_encrypted_local::verify_restored_source_tail_backup_with_resources(
            low_level, receipt, deadline,
        )
        .map(|_| ())
        .map_err(crate::engine::replication::replication_error)
    }

    pub(super) fn import_encrypted_replication_backup(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        receipt: &cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt,
    ) -> Result<()> {
        let hook = required_replication_hook(config, "restore")?;
        let deadline = config.encrypted_replication.owner_deadline();
        let (operation, _observer) = resources
            .governor
            .observe_operation(
                &resources.encrypted_replication_backup_memory,
                config.encrypted_replication.operation_io_limits,
                deadline,
            )
            .map_err(crate::engine::replication::replication_error)?;
        let root = config.data_dir.join(EncryptedReplicationBackup::ROOT);
        let low_level = replication_backup_resources(config, resources, &root, &operation, &hook)?;
        cognivium_replication_encrypted_local::restore_source_tail_backup_with_resources(
            low_level, receipt, deadline,
        )
        .map(|_| ())
        .map_err(crate::engine::replication::replication_error)
    }
}

fn required_replication_hook(config: &DatabaseConfig, operation: &str) -> Result<Digest> {
    crate::engine::backup::hook_trust_snapshot_digest(config)?.ok_or_else(|| Error::CodedConflict {
        code: "HOOK_TRUST_SNAPSHOT_REQUIRED".into(),
        message: format!("encrypted replication {operation} requires a Hook trust snapshot"),
    })
}

fn replication_backup_resources<'a>(
    config: &DatabaseConfig,
    resources: &'a EncryptedBootstrapResources,
    root: &'a Path,
    operation: &'a DeviceIoGovernor,
    hook: &'a Digest,
) -> Result<cognivium_replication_encrypted_local::EncryptedSourceBackupResources<'a>> {
    cognivium_replication_encrypted_local::EncryptedSourceBackupResources::new(
        root,
        operation,
        &resources.encrypted_replication_backup_memory,
        resources.provider.clone(),
        resources.root.database_id,
        resources.root.security_domain,
        &resources.root.active_key_id,
        &resources.root.historical_key_ids,
        hook,
        config.encrypted_replication.storage,
    )
    .map_err(crate::engine::replication::replication_error)
}

fn require_replication_manifest_files(
    manifest: &BackupManifest,
    metadata: &EncryptedReplicationBackup,
    receipt: &cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt,
) -> Result<()> {
    let prefix = format!("{}/", metadata.root());
    if manifest
        .files
        .keys()
        .filter(|name| name.starts_with(&prefix))
        .count()
        != receipt.files().len()
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted replication manifest inventory count differs from anchor".into(),
        });
    }
    for file in receipt.files() {
        let name = format!("{prefix}{}", file.relative_path());
        let Some(top) = manifest.files.get(&name) else {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted replication manifest omits an anchor member".into(),
            });
        };
        if top.bytes != file.bytes() || top.blake3 != file.digest().value {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted replication manifest member differs from anchor".into(),
            });
        }
    }
    Ok(())
}
