use std::path::Path;

use super::super::*;

const POINT_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_POINT";
const ACTION_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_ACTION";
const CORRUPTION_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CORRUPTION";
const CORRUPTION_MARKER_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CORRUPTION_MARKER";

pub(super) fn hit(point: &str) -> Result<()> {
    if std::env::var(POINT_ENV).as_deref() != Ok(point) {
        return Ok(());
    }
    match std::env::var(ACTION_ENV).as_deref() {
        Ok("error") => Err(Error::RecoveryRequired {
            code: "ENCRYPTED_MANAGED_GENERATION_INJECTED".into(),
            message: format!("encrypted managed generation injected failure at {point}"),
        }),
        Ok("panic") => panic!("encrypted managed generation injected panic at {point}"),
        Ok("term") => {
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::TERM)
                .expect("encrypted managed generation TERM injection must signal this process");
            std::process::abort();
        }
        Ok("kill") => {
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::KILL)
                .expect("encrypted managed generation KILL injection must signal this process");
            std::process::abort();
        }
        _ => std::process::exit(77),
    }
}

pub(super) fn corrupt_staging_if_requested(database: &Path) -> Result<()> {
    let Ok(kind) = std::env::var(CORRUPTION_ENV) else {
        return Ok(());
    };
    let target = match kind.as_str() {
        "index_format" => database.join("index-artifacts/FORMAT"),
        "wal_recovery" => {
            let mut members = std::fs::read_dir(database.join("wal"))?
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<std::io::Result<Vec<_>>>()?;
            members.sort();
            members
                .into_iter()
                .find(|path| {
                    path.is_file()
                        && !path
                            .file_name()
                            .is_some_and(|name| name.as_encoded_bytes().starts_with(b"MANIFEST"))
                })
                .ok_or_else(|| {
                    Error::InvalidInput(
                        "encrypted managed corruption fixture has no WAL recovery member".into(),
                    )
                })?
        }
        _ => {
            return Err(Error::InvalidInput(
                "unknown encrypted managed corruption fixture".into(),
            ));
        }
    };
    let mut bytes = std::fs::read(&target)?;
    let last = bytes.last_mut().ok_or_else(|| {
        Error::InvalidInput("encrypted managed corruption target is empty".into())
    })?;
    *last ^= 0x40;
    std::fs::write(&target, bytes)?;
    let marker = std::env::var_os(CORRUPTION_MARKER_ENV).ok_or_else(|| {
        Error::InvalidInput("encrypted managed corruption marker is absent".into())
    })?;
    std::fs::write(marker, target.as_os_str().as_encoded_bytes())?;
    Ok(())
}
