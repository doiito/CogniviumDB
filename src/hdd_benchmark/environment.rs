//! Fail-closed native platform and physical HDD identity capture.

use std::fs;
use std::path::Path;

#[cfg(test)]
use cognivium_testkit::benchmark::block_device::LeafBlockDevice;
use cognivium_testkit::benchmark::block_device::{LeafBlockTopology, PhysicalHddRequirements};
use cognivium_testkit::benchmark::command;
use cognivium_testkit::benchmark::native_architecture::NativeArchitectureEvidence;

use crate::{Error, Result};

#[derive(Debug, Clone)]
pub struct OperationalEnvironmentEvidence {
    native: NativeArchitectureEvidence,
    filesystem: String,
    topology: LeafBlockTopology,
    topology_digest: String,
}

impl OperationalEnvironmentEvidence {
    pub fn capture(
        root: impl AsRef<Path>,
        host_exclusive: bool,
        cache_protocol: &str,
    ) -> Result<Self> {
        let root = root.as_ref();
        let metadata = fs::symlink_metadata(root)?;
        if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
            return Err(invalid("operational root is not a regular directory"));
        }
        let root = fs::canonicalize(root)?;
        if root.starts_with("/tmp") || root.starts_with("/dev/shm") {
            return Err(invalid("operational root is on a volatile path"));
        }
        let root_text = root
            .to_str()
            .ok_or_else(|| invalid("operational root is not UTF-8"))?;
        let filesystem = command("findmnt", &["-T", root_text, "-n", "-o", "FSTYPE"])?;
        if filesystem.is_empty()
            || filesystem.len() > 64
            || filesystem
                .bytes()
                .any(|byte| !(byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
            || matches!(filesystem.as_str(), "tmpfs" | "ramfs")
        {
            return Err(invalid("operational filesystem identity is invalid"));
        }
        let native = NativeArchitectureEvidence::capture()?;
        native.require_native()?;
        let topology = LeafBlockTopology::discover(&root)?;
        let rejections = PhysicalHddRequirements {
            host_exclusive,
            cache_protocol: Some(cache_protocol),
        }
        .rejections(&topology);
        if !rejections.is_empty() {
            return Err(invalid(&format!(
                "physical HDD environment was rejected: {}",
                rejections.join("; ")
            )));
        }
        let topology_digest = topology.canonical_digest()?;
        Ok(Self {
            native,
            filesystem,
            topology,
            topology_digest,
        })
    }

    pub fn native(&self) -> &NativeArchitectureEvidence {
        &self.native
    }

    pub fn filesystem(&self) -> &str {
        &self.filesystem
    }

    pub fn topology(&self) -> &LeafBlockTopology {
        &self.topology
    }

    pub fn topology_digest(&self) -> &str {
        &self.topology_digest
    }

    pub fn leaf_names(&self) -> Vec<String> {
        self.topology.names().into_iter().collect()
    }

    pub fn require_same_mount(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let metadata = fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() {
            return Err(invalid("operational path is a symbolic link"));
        }
        let path = fs::canonicalize(path)?;
        let path = path
            .to_str()
            .ok_or_else(|| invalid("operational path is not UTF-8"))?;
        let actual = command("findmnt", &["-T", path, "-n", "-o", "MAJ:MIN"])?;
        if self.topology.mount_major_minor.as_deref() != Some(actual.as_str()) {
            return Err(invalid(
                "operational path is not on the attested block topology",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn synthetic(architecture: &str) -> Self {
        let raw = match architecture {
            "x86-64" => "x86_64",
            "arm64" => "aarch64",
            _ => panic!("unsupported synthetic architecture"),
        };
        let native =
            NativeArchitectureEvidence::from_raw(raw, raw, format!("{raw}-unknown-linux-gnu"))
                .unwrap();
        let topology = LeafBlockTopology {
            mount_major_minor: Some("8:1".into()),
            devices: vec![LeafBlockDevice {
                name: "sda".into(),
                rotational: Some(true),
                model: Some("Physical HDD".into()),
                logical_block_bytes: Some(512),
            }],
        };
        let topology_digest = topology.canonical_digest().unwrap();
        Self {
            native,
            filesystem: "ext4".into(),
            topology,
            topology_digest,
        }
    }
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volatile_roots_fail_before_platform_or_device_discovery() {
        // This is a rejection fixture, not a storage-performance workload.
        let directory = tempfile::tempdir_in("/tmp").unwrap();
        assert!(matches!(
            OperationalEnvironmentEvidence::capture(directory.path(), true, "warm"),
            Err(Error::InvalidInput(message)) if message.contains("volatile")
        ));
    }

    #[test]
    fn synthetic_identity_is_digest_bound_and_native() {
        let evidence = OperationalEnvironmentEvidence::synthetic("arm64");
        assert_eq!(evidence.native().require_native().unwrap(), "arm64");
        assert_eq!(evidence.topology_digest().len(), 64);
        assert_eq!(evidence.leaf_names(), vec!["sda".to_owned()]);
    }
}
