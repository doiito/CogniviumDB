//! Private staging and no-replace installation of a published encrypted backup.

use super::*;

impl EncryptedBootstrap {
    pub(in crate::engine) fn restore_published_backup_privately(
        backup: &Path,
        config: &DatabaseConfig,
        source_resources: &EncryptedBootstrapResources,
        target_resources: EncryptedBootstrapResources,
        replay: EncryptedReplayResources<'_>,
    ) -> Result<BackupManifest> {
        if source_resources.root.database_id != target_resources.root.database_id
            || source_resources.root.security_domain != target_resources.root.security_domain
        {
            return Err(Error::InvalidInput(
                "encrypted restore source and target trust identities differ".into(),
            ));
        }
        let target = &config.data_dir;
        let (parent, staging) = restore_parent_and_staging(target)?;
        let context = IoContext::bulk();
        let governor = target_resources.governor.clone();
        let _parent_lock = lock_restore_parent(parent, &governor, context)?;
        if named_entry_exists(target, &governor, context)? {
            return Err(Error::Conflict(
                "encrypted restore target already exists".into(),
            ));
        }
        let mut staging_config = config.clone();
        staging_config.data_dir = staging.clone();
        let mut source_history_digest = None;
        let (manifest, replication_receipt) = if named_entry_exists(&staging, &governor, context)? {
            let published = named_entry_exists(
                &staging.join(cognivium_backup_local::MANIFEST),
                &governor,
                context,
            )?;
            if !published && !named_entry_exists(&staging.join("FORMAT"), &governor, context)? {
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_RESTORE_STAGING_UNVERIFIED".into(),
                    message: format!(
                        "restore staging has no backup manifest or root format: {}",
                        staging.display()
                    ),
                });
            }
            let mut source_config = config.clone();
            source_config.data_dir = backup.to_path_buf();
            let (source, source_replication) = Self::verify_published_backup_restore_target(
                &source_config,
                source_resources,
                &replay,
            )?;
            if published {
                let (staged, staged_replication) = Self::verify_published_backup_restore_target(
                    &staging_config,
                    &target_resources,
                    &replay,
                )
                .map_err(|error| Error::RecoveryRequired {
                    code: "ENCRYPTED_RESTORE_STAGING_UNVERIFIED".into(),
                    message: format!(
                        "restore staging {} cannot be reused: {error}",
                        staging.display()
                    ),
                })?;
                if staged != source {
                    return Err(Error::RecoveryRequired {
                        code: "ENCRYPTED_RESTORE_STAGING_MISMATCH".into(),
                        message: format!(
                            "restore staging differs from source backup: {}",
                            staging.display()
                        ),
                    });
                }
                require_same_replication_receipt(
                    source_replication.as_ref(),
                    staged_replication.as_ref(),
                    &staging,
                )?;
                Self::finish_published_restore_staging(
                    &staging_config,
                    &target_resources,
                    &replay,
                    source.commit_seq,
                    source_replication.as_ref(),
                )?;
            } else if named_entry_exists(&staging.join("LOCK"), &governor, context)? {
                if let Some(receipt) = &source_replication {
                    Self::verify_restored_encrypted_replication_backup(
                        &staging_config,
                        &target_resources,
                        receipt,
                    )?;
                }
                source_history_digest = Some(Self::read_only_history_digest(
                    &source_config,
                    source_resources,
                    &replay,
                )?);
            } else {
                if let Some(receipt) = &source_replication {
                    Self::import_encrypted_replication_backup(
                        &staging_config,
                        &target_resources,
                        receipt,
                    )?;
                    Self::verify_restored_encrypted_replication_backup(
                        &staging_config,
                        &target_resources,
                        receipt,
                    )?;
                } else {
                    cognivium_backup_local::verify_files_without_manifest_with_governor(
                        &staging,
                        &source,
                        &BackupLimits::default(),
                        &governor,
                        context,
                    )
                    .map_err(|error| Error::RecoveryRequired {
                        code: "ENCRYPTED_RESTORE_STAGING_UNVERIFIED".into(),
                        message: format!(
                            "restore staging {} differs from source backup: {error}",
                            staging.display()
                        ),
                    })?;
                }
                Self::validate_backup_target(
                    &staging_config,
                    &target_resources,
                    &replay,
                    source.commit_seq,
                    BackupTargetLayout::Unpublished,
                    source_replication.is_some(),
                )
                .map_err(|error| Error::RecoveryRequired {
                    code: "ENCRYPTED_RESTORE_STAGING_UNVERIFIED".into(),
                    message: format!(
                        "restore staging {} fails semantic verification: {error}",
                        staging.display()
                    ),
                })?;
            }
            (source, source_replication)
        } else {
            Self::seed_private_restore_staging(
                backup,
                &staging,
                &staging_config,
                source_resources,
                &target_resources,
                &replay,
            )?
        };
        let history_replay = source_history_digest.map(|_| replay.clone());
        {
            let reopened = Self::open_nonempty_replayed(&staging_config, target_resources, replay)?;
            if reopened.state.commit_seq != manifest.commit_seq
                || reopened.wal.head() != manifest.commit_seq
                || reopened.storage.head().map_err(storage_error)?.0 != manifest.commit_seq
            {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "encrypted restore staging writable head differs from backup".into(),
                });
            }
            if let (Some(expected), Some(history_replay)) =
                (source_history_digest, history_replay.as_ref())
            {
                let observed = reopened
                    .private_history_digest(&staging_config, history_replay)
                    .map_err(|error| Error::RecoveryRequired {
                        code: "ENCRYPTED_RESTORE_STAGING_HISTORY_UNVERIFIED".into(),
                        message: format!(
                            "restore staging {} history could not be authenticated: {error}",
                            staging.display()
                        ),
                    })?;
                if observed != expected {
                    return Err(Error::RecoveryRequired {
                        code: "ENCRYPTED_RESTORE_STAGING_HISTORY_MISMATCH".into(),
                        message: format!(
                            "restore staging history differs from source backup: {}",
                            staging.display()
                        ),
                    });
                }
            }
        }
        #[cfg(test)]
        restore_crash_point("writable_staging")?;
        // All writable owners and the root lock are gone before namespace publication.
        super::super::io::sync_directory(&staging, &governor, context)?;
        let installed = super::super::io::metadata(&governor, context, || {
            match rustix::fs::renameat_with(
                rustix::fs::CWD,
                &staging,
                rustix::fs::CWD,
                target,
                rustix::fs::RenameFlags::NOREPLACE,
            ) {
                Ok(()) => Ok(true),
                Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY) => Ok(false),
                Err(error) => Err(std::io::Error::from_raw_os_error(error.raw_os_error())),
            }
        })?;
        if !installed {
            return Err(Error::Conflict(
                "encrypted restore target already exists".into(),
            ));
        }
        #[cfg(test)]
        restore_crash_point("renamed_before_parent_sync")?;
        super::super::io::sync_directory(parent, &governor, context).map_err(|error| {
            Error::RecoveryRequired {
                code: "ENCRYPTED_RESTORE_INSTALL_UNCERTAIN".into(),
                message: format!("restore target was renamed but parent sync failed: {error}"),
            }
        })?;
        let _replication_receipt = replication_receipt;
        Ok(manifest)
    }

    pub(in crate::engine) fn finalize_private_restore_install(
        backup: &Path,
        config: &DatabaseConfig,
        source_resources: &EncryptedBootstrapResources,
        target_resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<BackupManifest> {
        if source_resources.root.database_id != target_resources.root.database_id
            || source_resources.root.security_domain != target_resources.root.security_domain
        {
            return Err(Error::InvalidInput(
                "encrypted restore source and target trust identities differ".into(),
            ));
        }
        let target = &config.data_dir;
        let (parent, staging) = restore_parent_and_staging(target)?;
        let context = IoContext::bulk();
        let governor = &target_resources.governor;
        let _parent_lock = lock_restore_parent(parent, governor, context)?;
        if named_entry_exists(&staging, governor, context)? {
            return Err(Error::Conflict(
                "encrypted restore staging still exists beside installed target".into(),
            ));
        }
        if !named_entry_exists(target, governor, context)? {
            return Err(Error::NotFound);
        }
        let _target_lock = DatabaseLock::acquire_with_mode(
            target,
            governor,
            IoContext::commit_recovery(),
            DatabaseLockMode::ExistingReadOnly,
        )?;
        let mut source_config = config.clone();
        source_config.data_dir = backup.to_path_buf();
        let (manifest, replication) =
            Self::verify_published_backup_restore_target(&source_config, source_resources, replay)?;
        if let Some(receipt) = &replication {
            Self::verify_restored_encrypted_replication_backup(config, target_resources, receipt)?;
        }
        Self::validate_backup_target(
            config,
            target_resources,
            replay,
            manifest.commit_seq,
            BackupTargetLayout::Installed,
            replication.is_some(),
        )?;
        let source_digest =
            Self::read_only_history_digest(&source_config, source_resources, replay)?;
        let target_digest = Self::read_only_history_digest(config, target_resources, replay)?;
        if source_digest != target_digest {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_RESTORE_INSTALLED_HISTORY_MISMATCH".into(),
                message: format!(
                    "installed restore history differs from source backup: {}",
                    target.display()
                ),
            });
        }
        super::super::io::sync_directory(target, governor, context)?;
        super::super::io::sync_directory(parent, governor, context).map_err(|error| {
            Error::RecoveryRequired {
                code: "ENCRYPTED_RESTORE_INSTALL_UNCERTAIN".into(),
                message: format!("installed restore parent sync failed: {error}"),
            }
        })?;
        Ok(manifest)
    }

    pub(super) fn seed_private_restore_staging(
        backup: &Path,
        staging: &Path,
        config: &DatabaseConfig,
        source_resources: &EncryptedBootstrapResources,
        target_resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<(
        BackupManifest,
        Option<cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt>,
    )> {
        if config.data_dir != staging {
            return Err(Error::InvalidInput(
                "encrypted restore configuration differs from staging path".into(),
            ));
        }
        if source_resources.root.database_id != target_resources.root.database_id
            || source_resources.root.security_domain != target_resources.root.security_domain
        {
            return Err(Error::InvalidInput(
                "encrypted restore source and target trust identities differ".into(),
            ));
        }
        let mut source_config = config.clone();
        source_config.data_dir = backup.to_path_buf();
        let (source_manifest, source_replication) =
            Self::verify_published_backup_restore_target(&source_config, source_resources, replay)?;
        let io = BackupIo::new(
            source_resources.governor.clone(),
            target_resources.governor.clone(),
            IoContext::bulk(),
        )
        .with_capacity_emergency_reserve_bytes(config.backup_capacity_emergency_reserve_bytes)
        .map_err(crate::engine::backup::backup_error)?;
        let copied = cognivium_backup_local::seed_verified_snapshot_with_io(
            backup,
            staging,
            &BackupLimits::default(),
            &io,
        )
        .map_err(crate::engine::backup::backup_error)?;
        if copied != source_manifest {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted restore staging manifest differs from verified source".into(),
            });
        }
        #[cfg(test)]
        restore_crash_point("published_staging")?;
        let mut staging_config = config.clone();
        staging_config.data_dir = staging.to_path_buf();
        let (staged, staged_replication) = Self::verify_published_backup_restore_target(
            &staging_config,
            target_resources,
            replay,
        )?;
        if staged != source_manifest {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted restore staging verification changed its manifest".into(),
            });
        }
        require_same_replication_receipt(
            source_replication.as_ref(),
            staged_replication.as_ref(),
            staging,
        )?;
        Self::finish_published_restore_staging(
            &staging_config,
            target_resources,
            replay,
            source_manifest.commit_seq,
            source_replication.as_ref(),
        )?;
        #[cfg(test)]
        restore_crash_point("plain_staging")?;
        Ok((source_manifest, source_replication))
    }

    fn finish_published_restore_staging(
        config: &DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
        expected_head: u64,
        replication: Option<&cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt>,
    ) -> Result<()> {
        super::super::io::remove_file(
            &config.data_dir.join(cognivium_backup_local::MANIFEST),
            &resources.governor,
            IoContext::bulk(),
        )?;
        super::super::io::sync_directory(&config.data_dir, &resources.governor, IoContext::bulk())?;
        if let Some(receipt) = replication {
            Self::import_encrypted_replication_backup(config, resources, receipt)?;
            Self::verify_restored_encrypted_replication_backup(config, resources, receipt)?;
        }
        Self::validate_backup_target(
            config,
            resources,
            replay,
            expected_head,
            BackupTargetLayout::Unpublished,
            replication.is_some(),
        )
    }
}

fn require_same_replication_receipt(
    expected: Option<&cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt>,
    actual: Option<&cognivium_replication_encrypted_local::EncryptedSourceBackupReceipt>,
    staging: &Path,
) -> Result<()> {
    if !matches!((expected, actual), (None, None))
        && !matches!((expected, actual), (Some(left), Some(right)) if left.same_authority(right))
    {
        return Err(Error::RecoveryRequired {
            code: "ENCRYPTED_RESTORE_STAGING_MISMATCH".into(),
            message: format!(
                "restore staging differs from source replication backup: {}",
                staging.display()
            ),
        });
    }
    Ok(())
}

fn restore_parent_and_staging(target: &Path) -> Result<(&Path, PathBuf)> {
    let parent = target.parent().ok_or_else(|| {
        Error::InvalidInput("encrypted restore target has no parent directory".into())
    })?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let target_name = target
        .file_name()
        .ok_or_else(|| Error::InvalidInput("encrypted restore target has no file name".into()))?;
    let staging = parent.join(format!(
        ".cognivium-restore-{}",
        blake3::hash(target_name.as_encoded_bytes())
    ));
    Ok((parent, staging))
}

fn lock_restore_parent(
    parent: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<fs::File> {
    let file = super::super::io::metadata(governor, context, || {
        let named = fs::symlink_metadata(parent)?;
        if !named.file_type().is_dir() {
            return Err(std::io::Error::other(
                "encrypted restore parent is not a directory",
            ));
        }
        let opened = fs::File::open(parent)?;
        if !opened.metadata()?.is_dir() {
            return Err(std::io::Error::other(
                "encrypted restore parent changed type",
            ));
        }
        Ok(opened)
    })?;
    let locked = super::super::io::metadata(governor, context, || {
        match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(true),
            Err(rustix::io::Errno::AGAIN) => Ok(false),
            Err(error) => Err(std::io::Error::from_raw_os_error(error.raw_os_error())),
        }
    })?;
    if !locked {
        return Err(Error::Conflict("encrypted restore parent is busy".into()));
    }
    Ok(file)
}

fn named_entry_exists(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<bool> {
    super::super::io::metadata(governor, context, || match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    })
}

#[cfg(test)]
fn restore_crash_point(point: &str) -> Result<()> {
    if std::env::var("COGNIVIUM_ENCRYPTED_RESTORE_PROCESS_EXIT_AT").as_deref() != Ok(point) {
        return Ok(());
    }
    match std::env::var("COGNIVIUM_ENCRYPTED_RESTORE_PROCESS_ACTION").as_deref() {
        Ok("error") => Err(Error::RecoveryRequired {
            code: "ENCRYPTED_RESTORE_INJECTED".into(),
            message: format!("encrypted restore injected failure at {point}"),
        }),
        Ok("panic") => panic!("encrypted restore injected panic at {point}"),
        Ok("term") => {
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::TERM)
                .expect("encrypted restore TERM injection must signal the current process");
            std::process::abort();
        }
        Ok("kill") => {
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::KILL)
                .expect("encrypted restore KILL injection must signal the current process");
            std::process::abort();
        }
        _ => std::process::exit(77),
    }
}
