use crate::{
    ReclaimReport, RecoveryPackConfig, files, format,
    model::{ReclaimFaultPoint, ReclaimHooks},
    resources::RecoveryPackIo,
};
use cognivium_common::{Deadline, Result};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::path::Path;

#[cfg(any(test, feature = "fault-injection"))]
#[derive(Debug, Clone)]
pub struct EncryptedReclaimFaultControl {
    deadline: Deadline,
    controller: crate::ReclaimFaultController,
}

#[cfg(any(test, feature = "fault-injection"))]
impl EncryptedReclaimFaultControl {
    pub const fn new(deadline: Deadline, controller: crate::ReclaimFaultController) -> Self {
        Self {
            deadline,
            controller,
        }
    }
}

/// Remove only canonical, inactive pack artifacts. The caller must first prove
/// the active descriptor and exclude concurrent pack publication.
pub fn reconcile(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
) -> Result<ReclaimReport> {
    reconcile_with_governor(
        directory,
        active_file_name,
        config,
        &crate::default_governor()?,
        IoContext::maintenance(),
    )
}

pub fn reconcile_with_governor(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<ReclaimReport> {
    reconcile_inner(
        directory,
        active_file_name,
        config,
        RecoveryPackIo::unbounded(governor, context, None),
        false,
        &ReclaimHooks::default(),
    )
}

pub fn reconcile_with_governor_and_counters(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &crate::RecoveryPackNamespaceCounters,
) -> Result<ReclaimReport> {
    reconcile_inner(
        directory,
        active_file_name,
        config,
        RecoveryPackIo::unbounded(governor, context, Some(counters)),
        false,
        &ReclaimHooks::default(),
    )
}

/// The caller holds the exclusive database root lock and excludes retained
/// backup/read leases. It must authenticate the active v2 descriptor and its
/// WAL anchor before invoking this physical namespace cleanup.
pub fn reconcile_encrypted_with_governor(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<ReclaimReport> {
    reconcile_inner(
        directory,
        active_file_name,
        config,
        RecoveryPackIo::unbounded(governor, context, None),
        true,
        &ReclaimHooks::default(),
    )
}

pub fn reconcile_encrypted_with_governor_and_counters(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &crate::RecoveryPackNamespaceCounters,
) -> Result<ReclaimReport> {
    reconcile_inner(
        directory,
        active_file_name,
        config,
        RecoveryPackIo::unbounded(governor, context, Some(counters)),
        true,
        &ReclaimHooks::default(),
    )
}

/// Deadline-aware encrypted namespace retirement. The same absolute endpoint
/// is used for validation, mutation, and the directory durability barrier.
pub fn reconcile_encrypted_with_governor_and_counters_until(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &crate::RecoveryPackNamespaceCounters,
    deadline: Deadline,
) -> Result<ReclaimReport> {
    reconcile_inner(
        directory,
        active_file_name,
        config,
        RecoveryPackIo::until(governor, context, Some(counters), deadline),
        true,
        &ReclaimHooks::default(),
    )
}

#[cfg(any(test, feature = "fault-injection"))]
pub fn reconcile_encrypted_with_faults_and_counters_until(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &crate::RecoveryPackNamespaceCounters,
    control: EncryptedReclaimFaultControl,
) -> Result<ReclaimReport> {
    let hooks = ReclaimHooks {
        controller: control.controller,
    };
    reconcile_inner(
        directory,
        active_file_name,
        config,
        RecoveryPackIo::until(governor, context, Some(counters), control.deadline),
        true,
        &hooks,
    )
}

fn reconcile_inner(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
    encrypted: bool,
    hooks: &ReclaimHooks,
) -> Result<ReclaimReport> {
    config.validate()?;
    if active_file_name.is_some_and(|active| {
        if encrypted {
            files::parse_encrypted_pack_name(active).is_none()
        } else {
            files::parse_pack_name(active).is_none()
        }
    }) {
        return Err(format::corrupt("invalid active recovery pack name"));
    }
    if !crate::namespace::path_exists(directory, io)? {
        if active_file_name.is_some() && encrypted {
            return Err(format::corrupt(
                "active encrypted recovery directory is missing",
            ));
        }
        return Ok(ReclaimReport::default());
    }
    crate::namespace::ensure_directory(directory, io)?;
    let mut report = if encrypted {
        crate::namespace::reconcile_encrypted(directory, active_file_name, config, io, hooks)?
    } else {
        crate::namespace::reconcile(directory, active_file_name, config, io, hooks)?
    };
    // Encrypted online retirement may be retrying a call that removed every
    // inactive file but failed its directory durability barrier. Reissue the
    // barrier after every successful encrypted validation so that sync debt
    // can converge even when this mutation pass has nothing left to delete.
    if report.deleted_files > 0 || encrypted {
        let synced = hooks
            .hit(ReclaimFaultPoint::BeforeDirectorySync)
            .and_then(|()| files::sync_directory(directory, io))
            .and_then(|()| hooks.hit(ReclaimFaultPoint::DirectorySynced));
        if synced.is_err() {
            report.directory_sync_pending = true;
            report.last_error_code = Some("RECOVERY_PACK_RECLAIM_SYNC".into());
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publish;
    #[cfg(unix)]
    use cognivium_testkit::{
        fault::FaultAction,
        process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker},
    };
    use std::fs;
    #[cfg(unix)]
    use std::{os::unix::process::ExitStatusExt, panic::AssertUnwindSafe, process::Command};

    #[cfg(unix)]
    const RECLAIM_PROCESS_CHILD: &str = "reclaim::tests::process_encrypted_reclaim_worker";

    #[test]
    fn reconcile_keeps_only_active_pack_and_removes_crash_temporary() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let first = publish(root.path(), &config, 1, |sink| sink(1, b"one")).unwrap();
        let second = publish(root.path(), &config, 1, |sink| sink(1, b"two")).unwrap();
        let temporary = root.path().join(files::temporary_name(99));
        fs::write(&temporary, b"partial").unwrap();
        let report = reconcile(root.path(), Some(&second.descriptor.file_name), &config).unwrap();
        assert_eq!(report.deleted_files, 2);
        assert_eq!(report.pending_files, 0);
        assert!(!first.path.exists());
        assert!(!temporary.exists());
        assert!(second.path.exists());
        crate::verify(root.path(), &second.descriptor, &config).unwrap();
    }

    #[test]
    fn reconcile_rejects_unknown_or_nonregular_entries_without_deleting_them() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let unknown = root.path().join("unknown");
        fs::write(&unknown, b"preserve").unwrap();
        assert!(reconcile(root.path(), None, &config).is_err());
        assert_eq!(fs::read(unknown).unwrap(), b"preserve");
    }

    #[test]
    fn encrypted_reconcile_validates_before_delete_and_keeps_active_and_high_water() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let governor = crate::default_governor().unwrap();
        let counters = crate::RecoveryPackNamespaceCounters::default();
        let context = IoContext::maintenance();
        let names: Vec<_> = (1..=3).map(files::encrypted_pack_name).collect();
        for name in &names {
            fs::write(root.path().join(name), b"opaque ciphertext").unwrap();
        }
        let temporary = root.path().join(files::temporary_name(4));
        fs::write(&temporary, b"interrupted publication").unwrap();
        let unknown = root.path().join("unexpected.txt");
        fs::write(&unknown, b"preserve").unwrap();
        assert!(
            reconcile_encrypted_with_governor_and_counters(
                root.path(),
                Some(&names[1]),
                &config,
                &governor,
                context,
                &counters,
            )
            .is_err()
        );
        assert_eq!(counters.snapshot().reconcile_mutation_passes, 0);
        assert!(names.iter().all(|name| root.path().join(name).exists()));
        assert!(temporary.exists());
        fs::remove_file(unknown).unwrap();
        #[cfg(unix)]
        {
            let symlink = root.path().join(files::encrypted_pack_name(5));
            std::os::unix::fs::symlink(root.path().join(&names[0]), &symlink).unwrap();
            assert!(
                reconcile_encrypted_with_governor(
                    root.path(),
                    Some(&names[1]),
                    &config,
                    &governor,
                    context,
                )
                .is_err()
            );
            assert!(names.iter().all(|name| root.path().join(name).exists()));
            assert!(temporary.exists());
            fs::remove_file(symlink).unwrap();
        }
        assert!(
            reconcile_encrypted_with_governor(
                root.path(),
                Some(&files::encrypted_pack_name(4)),
                &config,
                &governor,
                context,
            )
            .is_err()
        );
        assert!(names.iter().all(|name| root.path().join(name).exists()));

        let report = reconcile_encrypted_with_governor_and_counters(
            root.path(),
            Some(&names[1]),
            &config,
            &governor,
            context,
            &counters,
        )
        .unwrap();
        assert_eq!(report.deleted_files, 2);
        assert_eq!(report.pending_files, 0);
        assert!(!report.directory_sync_pending);
        assert!(!root.path().join(&names[0]).exists());
        assert!(root.path().join(&names[1]).exists());
        assert!(root.path().join(&names[2]).exists());
        assert!(!temporary.exists());
        assert_eq!(counters.snapshot().reconcile_mutation_passes, 1);
        assert_eq!(
            files::prepare_encrypted(
                root.path(),
                &config,
                RecoveryPackIo::unbounded(&governor, context, None),
            )
            .unwrap()
            .0
            .next_id,
            4
        );
    }

    #[test]
    fn encrypted_reconcile_missing_active_directory_is_not_success() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let governor = crate::default_governor().unwrap();
        assert!(
            reconcile_encrypted_with_governor(
                &root.path().join("missing"),
                Some(&files::encrypted_pack_name(1)),
                &config,
                &governor,
                IoContext::maintenance(),
            )
            .is_err()
        );
    }

    #[test]
    fn encrypted_reconcile_reissues_directory_sync_without_new_deletions() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let governor = crate::default_governor().unwrap();
        let active = files::encrypted_pack_name(1);
        fs::write(root.path().join(&active), b"opaque ciphertext").unwrap();
        let context = IoContext::maintenance();
        let before = governor.snapshot().unwrap().classes[&context.class].metadata_admitted_total;

        let report = reconcile_encrypted_with_governor(
            root.path(),
            Some(&active),
            &config,
            &governor,
            context,
        )
        .unwrap();

        assert_eq!(report, ReclaimReport::default());
        let after = governor.snapshot().unwrap().classes[&context.class].metadata_admitted_total;
        // path/dir validation (2), validation scan (2), mutation scan (2),
        // then directory validation plus fsync (2). The final two admissions
        // are the durability retry that used to be skipped on a no-op pass.
        assert_eq!(after - before, 8);
    }

    #[test]
    fn expired_encrypted_reconcile_deadline_performs_zero_mutation() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let governor = crate::default_governor().unwrap();
        let counters = crate::RecoveryPackNamespaceCounters::default();
        let first = files::encrypted_pack_name(1);
        let active = files::encrypted_pack_name(2);
        let temporary = files::temporary_name(3);
        fs::write(root.path().join(&first), b"old ciphertext").unwrap();
        fs::write(root.path().join(&active), b"active ciphertext").unwrap();
        fs::write(root.path().join(&temporary), b"interrupted publication").unwrap();

        let error = reconcile_encrypted_with_governor_and_counters_until(
            root.path(),
            Some(&active),
            &config,
            &governor,
            IoContext::maintenance(),
            &counters,
            Deadline::after(std::time::Duration::ZERO),
        )
        .unwrap_err();

        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(
            fs::read(root.path().join(first)).unwrap(),
            b"old ciphertext"
        );
        assert_eq!(
            fs::read(root.path().join(active)).unwrap(),
            b"active ciphertext"
        );
        assert_eq!(
            fs::read(root.path().join(temporary)).unwrap(),
            b"interrupted publication"
        );
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.reconcile_validation_passes, 0);
        assert_eq!(snapshot.reconcile_mutation_passes, 0);
        assert_eq!(snapshot.admission_failures, 1);
    }

    #[test]
    #[cfg(unix)]
    fn process_encrypted_reclaim_fault_matrix_converges() {
        for (index, point) in ReclaimFaultPoint::ALL.iter().enumerate() {
            for mode in ["error", "panic", "exit", "term", "kill"] {
                let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let directory = root.path().join("packs");
                fs::create_dir(&directory).unwrap();
                let active = files::encrypted_pack_name(2);
                fs::write(
                    directory.join(files::encrypted_pack_name(1)),
                    b"old ciphertext",
                )
                .unwrap();
                fs::write(directory.join(&active), b"active ciphertext").unwrap();
                fs::write(
                    directory.join(files::temporary_name(3)),
                    b"publication temporary",
                )
                .unwrap();
                let directory = directory.canonicalize().unwrap();
                let marker = root.path().join("reclaim-paused");
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .args([
                        RECLAIM_PROCESS_CHILD,
                        "--exact",
                        "--nocapture",
                        "--test-threads=1",
                    ])
                    .env("COGNIVIUM_PACK_RECLAIM_ROOT", &directory)
                    .env("COGNIVIUM_PACK_RECLAIM_POINT", index.to_string())
                    .env(
                        "COGNIVIUM_PACK_RECLAIM_MODE",
                        if matches!(mode, "term" | "kill") {
                            "pause"
                        } else {
                            mode
                        },
                    )
                    .env("COGNIVIUM_PACK_RECLAIM_MARKER", &marker);
                let mut child = ChildGuard(command.spawn().unwrap());
                let status = if matches!(mode, "term" | "kill") {
                    wait_for_pause_marker(&mut child, &marker).unwrap();
                    signal_and_wait(
                        &mut child,
                        if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        },
                    )
                    .unwrap()
                } else {
                    child.wait().unwrap()
                };
                match mode {
                    "error" => assert_eq!(status.code(), Some(88), "{point:?}/{mode}"),
                    "panic" => assert_eq!(status.code(), Some(87), "{point:?}/{mode}"),
                    "exit" => assert_eq!(status.code(), Some(86), "{point:?}/{mode}"),
                    "term" => assert_eq!(status.signal(), Some(15), "{point:?}/{mode}"),
                    "kill" => assert_eq!(status.signal(), Some(9), "{point:?}/{mode}"),
                    _ => unreachable!(),
                }

                let report = reconcile_encrypted_with_governor(
                    &directory,
                    Some(&active),
                    &RecoveryPackConfig::default(),
                    &crate::default_governor().unwrap(),
                    IoContext::maintenance(),
                )
                .unwrap();
                assert_eq!(report.pending_files, 0, "{point:?}/{mode}");
                assert!(!report.directory_sync_pending, "{point:?}/{mode}");
                let names: Vec<_> = fs::read_dir(&directory)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                assert_eq!(
                    names,
                    [std::ffi::OsString::from(&active)],
                    "{point:?}/{mode}"
                );
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn process_encrypted_reclaim_worker() {
        let Some(root) = std::env::var_os("COGNIVIUM_PACK_RECLAIM_ROOT") else {
            return;
        };
        let root = std::path::PathBuf::from(root);
        let point = ReclaimFaultPoint::ALL[std::env::var("COGNIVIUM_PACK_RECLAIM_POINT")
            .unwrap()
            .parse::<usize>()
            .unwrap()];
        let mode = std::env::var("COGNIVIUM_PACK_RECLAIM_MODE").unwrap();
        let controller = crate::ReclaimFaultController::default();
        match mode.as_str() {
            "error" => controller.arm(point, 1, FaultAction::Error).unwrap(),
            "panic" => controller.arm(point, 1, FaultAction::Panic).unwrap(),
            "exit" => controller.arm(point, 1, FaultAction::Exit).unwrap(),
            "pause" => controller
                .arm_pause(
                    point,
                    1,
                    std::env::var_os("COGNIVIUM_PACK_RECLAIM_MARKER")
                        .unwrap()
                        .into(),
                    b"encrypted-recovery-pack-reclaim".to_vec(),
                )
                .unwrap(),
            _ => panic!("unknown RecoveryPack reclaim fault mode"),
        }
        let config = RecoveryPackConfig::default();
        let governor = crate::default_governor().unwrap();
        let counters = crate::RecoveryPackNamespaceCounters::default();
        let run = || {
            reconcile_encrypted_with_faults_and_counters_until(
                &root,
                Some(&files::encrypted_pack_name(2)),
                &config,
                &governor,
                IoContext::maintenance(),
                &counters,
                EncryptedReclaimFaultControl::new(Deadline::unbounded(), controller.clone()),
            )
        };
        if mode == "panic" {
            assert!(std::panic::catch_unwind(AssertUnwindSafe(run)).is_err());
            assert!(controller.was_triggered());
            std::process::exit(87);
        }
        let result = run();
        if mode == "error" {
            let report = result.unwrap();
            assert!(report.pending_files > 0 || report.directory_sync_pending);
            assert!(controller.was_triggered());
            std::process::exit(88);
        }
        result.unwrap();
        panic!("RecoveryPack reclaim process fault did not trigger");
    }
}
