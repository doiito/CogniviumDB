use std::collections::BTreeSet;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use cognivium_soak_certification::{
    BuildEvidence, FinalReportEnvironment, Hex32, LeafDeviceEvidence, OperationLatencyStatus,
    RootRole, RootStorageEvidence, RuntimeEvidence, StorageTopologyStatus,
};

use crate::error::{AppError, Result};
use crate::mounts;
use crate::paths::RuntimeRoots;

const MAX_OS_RELEASE_BYTES: u64 = 64 * 1024;
const MAX_SYSFS_VALUE_BYTES: u64 = 4 * 1024;
const MAX_TOPOLOGY_DEVICES: usize = 64;
const MAX_TOPOLOGY_DEPTH: usize = 16;

pub fn capture(roots: &RuntimeRoots) -> Result<FinalReportEnvironment> {
    let uname = rustix::system::uname();
    let kernel_release = c_string(uname.release(), "kernel release")?;
    let kernel_machine = c_string(uname.machine(), "kernel machine")?;
    let target_arch = std::env::consts::ARCH.to_owned();
    let (os_id, os_version_id) = os_release()?;
    let native_execution = machine_matches(&kernel_machine, &target_arch);
    let values = [
        (RootRole::Control, roots.control.as_path()),
        (RootRole::Database, roots.database.as_path()),
        (RootRole::Backup, roots.backups.as_path()),
        (RootRole::Restore, roots.restores.as_path()),
    ];
    let root_evidence = values
        .into_iter()
        .map(|(role, path)| storage_evidence(role, path))
        .collect::<Result<Vec<_>>>()?;
    Ok(FinalReportEnvironment {
        build: BuildEvidence {
            package_rust_version: env!("CARGO_PKG_RUST_VERSION").to_owned(),
            rustc_release: env!("COGNIVIUM_BUILD_RUSTC_RELEASE").to_owned(),
            rustc_host: env!("COGNIVIUM_BUILD_RUSTC_HOST").to_owned(),
            rustc_commit: optional_build_value(env!("COGNIVIUM_BUILD_RUSTC_COMMIT")),
            source_revision: optional_build_value(env!("COGNIVIUM_BUILD_REVISION")),
            source_dirty: parse_optional_bool(env!("COGNIVIUM_BUILD_DIRTY"))?,
        },
        runtime: RuntimeEvidence {
            os_id,
            os_version_id,
            kernel_release,
            kernel_machine,
            compile_target_arch: target_arch,
            native_execution,
        },
        roots: root_evidence,
        profile_production_ready: false,
        operation_latency_status: OperationLatencyStatus::UnavailableInEvent1_1,
    })
}

fn storage_evidence(role: RootRole, path: &Path) -> Result<RootStorageEvidence> {
    let mount = mounts::for_path(path)?;
    let (topology_status, leaf_devices) = leaf_devices(&mount.major_minor, &mount.filesystem)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-soak-root-path-v1");
    hasher.update(&(path.as_os_str().as_bytes().len() as u64).to_le_bytes());
    hasher.update(path.as_os_str().as_bytes());
    Ok(RootStorageEvidence {
        role,
        canonical_path_digest: Hex32::new(*hasher.finalize().as_bytes()),
        filesystem: mount.filesystem,
        mount_source: mount.source,
        mount_major_minor: mount.major_minor,
        read_only: mount.read_only,
        volatile: mounts::is_volatile(path)?,
        topology_status,
        leaf_devices,
        // sysfs observations alone cannot prove an exclusive physical device.
        physical_media_verified: false,
        // The current worker records process backend bytes, not leaf counters.
        physical_io_available: false,
    })
}

fn leaf_devices(
    major_minor: &str,
    filesystem: &str,
) -> Result<(StorageTopologyStatus, Vec<LeafDeviceEvidence>)> {
    let start = Path::new("/sys/dev/block").join(major_minor);
    match fs::symlink_metadata(&start) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let status = if non_block_filesystem(filesystem) {
                StorageTopologyStatus::NotBlockDevice
            } else {
                StorageTopologyStatus::Unavailable
            };
            return Ok((status, Vec::new()));
        }
        Err(error) => {
            return Err(AppError::new(
                "SOAK_ENVIRONMENT_IO",
                format!("inspect {}: {error}", start.display()),
            ));
        }
        Ok(_) => {}
    }
    let start = fs::canonicalize(&start).map_err(|error| {
        AppError::new(
            "SOAK_ENVIRONMENT_IO",
            format!("resolve {}: {error}", start.display()),
        )
    })?;
    let mut pending = vec![(start, 0_usize)];
    let mut visited = BTreeSet::new();
    let mut leaves = Vec::new();
    while let Some((device, depth)) = pending.pop() {
        if depth > MAX_TOPOLOGY_DEPTH || visited.len() >= MAX_TOPOLOGY_DEVICES {
            return Ok((StorageTopologyStatus::Ambiguous, Vec::new()));
        }
        let identity = required_trimmed(&device.join("dev"), "block device identity")?;
        validate_major_minor(&identity)?;
        if !visited.insert(identity) {
            continue;
        }
        let slaves = device.join("slaves");
        let mut children = Vec::new();
        match fs::read_dir(&slaves) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry
                        .map_err(|error| AppError::new("SOAK_ENVIRONMENT_IO", error.to_string()))?;
                    children.push(fs::canonicalize(entry.path()).map_err(|error| {
                        AppError::new(
                            "SOAK_ENVIRONMENT_IO",
                            format!("resolve block slave: {error}"),
                        )
                    })?);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(AppError::new(
                    "SOAK_ENVIRONMENT_IO",
                    format!("read {}: {error}", slaves.display()),
                ));
            }
        }
        if children.is_empty() {
            leaves.push(leaf_evidence(&device)?);
        } else {
            children.sort();
            for child in children.into_iter().rev() {
                pending.push((child, depth + 1));
            }
        }
    }
    if leaves.is_empty() {
        return Ok((StorageTopologyStatus::Ambiguous, Vec::new()));
    }
    leaves.sort_by(|left, right| left.major_minor.cmp(&right.major_minor));
    if leaves
        .windows(2)
        .any(|pair| pair[0].major_minor == pair[1].major_minor)
    {
        return Ok((StorageTopologyStatus::Ambiguous, Vec::new()));
    }
    Ok((StorageTopologyStatus::Complete, leaves))
}

fn leaf_evidence(device: &Path) -> Result<LeafDeviceEvidence> {
    let major_minor = required_trimmed(&device.join("dev"), "leaf device identity")?;
    validate_major_minor(&major_minor)?;
    let model = ancestor_value(device, Path::new("device/model"))?.unwrap_or_default();
    let rotational = ancestor_value(device, Path::new("queue/rotational"))?
        .map(|value| parse_flag(&value, "rotational"))
        .transpose()?;
    let logical_block_bytes = ancestor_value(device, Path::new("queue/logical_block_size"))?
        .map(|value| parse_positive_u64(&value, "logical block size"))
        .transpose()?;
    let lower_model = model.to_ascii_lowercase();
    let virtual_device = device
        .components()
        .any(|component| component.as_os_str() == "virtual")
        || ["virtual", "qemu", "vmware", "vbox"]
            .iter()
            .any(|marker| lower_model.contains(marker));
    Ok(LeafDeviceEvidence {
        major_minor,
        model,
        rotational,
        logical_block_bytes,
        virtual_device,
    })
}

fn ancestor_value(device: &Path, relative: &Path) -> Result<Option<String>> {
    let mut current = Some(device);
    for _ in 0..=4 {
        let Some(path) = current else {
            break;
        };
        if let Some(value) = optional_trimmed(&path.join(relative))? {
            return Ok(Some(value));
        }
        current = path.parent();
    }
    Ok(None)
}

fn optional_trimmed(path: &Path) -> Result<Option<String>> {
    match fs::metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(AppError::new(
            "SOAK_ENVIRONMENT_IO",
            format!("inspect {}: {error}", path.display()),
        )),
        Ok(metadata) if metadata.len() > MAX_SYSFS_VALUE_BYTES => Err(AppError::limit(format!(
            "environment value {} exceeds its byte limit",
            path.display()
        ))),
        Ok(_) => {
            let value = fs::read_to_string(path).map_err(|error| {
                AppError::new(
                    "SOAK_ENVIRONMENT_IO",
                    format!("read {}: {error}", path.display()),
                )
            })?;
            let value = value.trim().to_owned();
            if value.len() > MAX_SYSFS_VALUE_BYTES as usize || value.chars().any(char::is_control) {
                return Err(AppError::corrupt("environment value is invalid"));
            }
            Ok(Some(value))
        }
    }
}

fn required_trimmed(path: &Path, name: &str) -> Result<String> {
    optional_trimmed(path)?.ok_or_else(|| AppError::corrupt(format!("{name} is missing")))
}

fn os_release() -> Result<(String, String)> {
    let metadata = fs::metadata("/etc/os-release")
        .map_err(|error| AppError::new("SOAK_ENVIRONMENT_IO", error.to_string()))?;
    if metadata.len() > MAX_OS_RELEASE_BYTES {
        return Err(AppError::limit("/etc/os-release exceeds 64 KiB"));
    }
    let text = fs::read_to_string("/etc/os-release")
        .map_err(|error| AppError::new("SOAK_ENVIRONMENT_IO", error.to_string()))?;
    if text.len() as u64 > MAX_OS_RELEASE_BYTES {
        return Err(AppError::limit("/etc/os-release exceeds 64 KiB"));
    }
    let id = os_field(&text, "ID").unwrap_or_else(|| "unknown".to_owned());
    let version = os_field(&text, "VERSION_ID").unwrap_or_else(|| "unknown".to_owned());
    Ok((id, version))
}

fn os_field(text: &str, key: &str) -> Option<String> {
    let raw = text
        .lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))?;
    let value = raw
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(raw);
    (!value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control))
        .then(|| value.to_owned())
}

fn c_string(value: &rustix::ffi::CStr, name: &str) -> Result<String> {
    let value = std::str::from_utf8(value.to_bytes())
        .map_err(|_| AppError::corrupt(format!("{name} is not UTF-8")))?;
    if value.is_empty() || value.len() > 512 || value.chars().any(char::is_control) {
        return Err(AppError::corrupt(format!("{name} is invalid")));
    }
    Ok(value.to_owned())
}

fn machine_matches(machine: &str, target: &str) -> bool {
    matches!(
        (machine, target),
        ("x86_64", "x86_64") | ("aarch64" | "arm64", "aarch64")
    )
}

fn optional_build_value(value: &str) -> Option<String> {
    (!value.is_empty() && value != "unknown").then(|| value.to_owned())
}

fn parse_optional_bool(value: &str) -> Result<Option<bool>> {
    match value {
        "" => Ok(None),
        "true" => Ok(Some(true)),
        "false" => Ok(Some(false)),
        _ => Err(AppError::corrupt("build dirty evidence is invalid")),
    }
}

fn parse_flag(value: &str, name: &str) -> Result<bool> {
    match value {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(AppError::corrupt(format!("{name} flag is invalid"))),
    }
}

fn parse_positive_u64(value: &str, name: &str) -> Result<u64> {
    let value = value
        .parse::<u64>()
        .map_err(|_| AppError::corrupt(format!("{name} is invalid")))?;
    if value == 0 {
        return Err(AppError::corrupt(format!("{name} is zero")));
    }
    Ok(value)
}

fn validate_major_minor(value: &str) -> Result<()> {
    let Some((major, minor)) = value.split_once(':') else {
        return Err(AppError::corrupt("block device identity is invalid"));
    };
    if major.is_empty()
        || minor.is_empty()
        || !major.bytes().all(|value| value.is_ascii_digit())
        || !minor.bytes().all(|value| value.is_ascii_digit())
    {
        return Err(AppError::corrupt("block device identity is invalid"));
    }
    Ok(())
}

fn non_block_filesystem(value: &str) -> bool {
    matches!(
        value,
        "overlay"
            | "tmpfs"
            | "ramfs"
            | "proc"
            | "sysfs"
            | "cgroup"
            | "cgroup2"
            | "nfs"
            | "nfs4"
            | "fuse"
            | "fuseblk"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn machine_and_os_release_parsing_are_strict() {
        assert!(machine_matches("x86_64", "x86_64"));
        assert!(machine_matches("arm64", "aarch64"));
        assert!(!machine_matches("x86_64", "aarch64"));
        assert_eq!(
            os_field("ID=debian\nVERSION_ID=\"13\"\n", "ID").unwrap(),
            "debian"
        );
        assert_eq!(
            os_field("ID=debian\nVERSION_ID=\"13\"\n", "VERSION_ID").unwrap(),
            "13"
        );
    }
}
