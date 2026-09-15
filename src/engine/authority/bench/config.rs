use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use cognivium_common::checksum::{Crc32KernelInfo, Crc32Mode, configure};
use cognivium_storage_columnar::PayloadCompression;
use cognivium_testkit::benchmark::block_device::{LeafBlockTopology, PhysicalHddRequirements};
use cognivium_testkit::benchmark::command;
use serde::Serialize;
use serde_json::{Value, json};

const DEFAULT_RECORDS: usize = 2_048;
const DEFAULT_PAYLOAD_BYTES: usize = 4 * 1024;
const DEFAULT_TENANTS: usize = 16;
const SAMPLES: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CodecArm {
    Raw,
    Lz4,
    Zstd,
}

impl CodecArm {
    pub(super) const ALL: [Self; 3] = [Self::Raw, Self::Lz4, Self::Zstd];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Lz4 => "adaptive_lz4_fast",
            Self::Zstd => "adaptive_zstd_level1",
        }
    }

    pub(super) const fn compression(self) -> PayloadCompression {
        match self {
            Self::Raw => PayloadCompression::Raw,
            Self::Lz4 => PayloadCompression::AdaptiveLz4Fast,
            Self::Zstd => PayloadCompression::AdaptiveZstdLevel1,
        }
    }

    pub(super) const fn index(self) -> usize {
        match self {
            Self::Raw => 0,
            Self::Lz4 => 1,
            Self::Zstd => 2,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct HddDeclaration {
    pub(super) media_recording: Option<String>,
    pub(super) rpm: Option<String>,
    pub(super) controller: Option<String>,
    pub(super) raid: Option<String>,
    pub(super) write_cache: Option<String>,
    pub(super) power_policy: Option<String>,
}

impl HddDeclaration {
    fn from_env() -> Self {
        Self {
            media_recording: optional("COGNIVIUM_AUTHORITY_HDD_RECORDING"),
            rpm: optional("COGNIVIUM_AUTHORITY_HDD_RPM"),
            controller: optional("COGNIVIUM_AUTHORITY_HDD_CONTROLLER"),
            raid: optional("COGNIVIUM_AUTHORITY_HDD_RAID"),
            write_cache: optional("COGNIVIUM_AUTHORITY_HDD_WRITE_CACHE"),
            power_policy: optional("COGNIVIUM_AUTHORITY_HDD_POWER_POLICY"),
        }
    }

    fn missing(&self) -> Vec<String> {
        [
            ("recording technology", &self.media_recording),
            ("RPM", &self.rpm),
            ("controller", &self.controller),
            ("RAID layout", &self.raid),
            ("write-cache policy", &self.write_cache),
            ("power policy", &self.power_policy),
        ]
        .into_iter()
        .filter(|(_, value)| value.is_none())
        .map(|(name, _)| format!("missing HDD {name}"))
        .collect()
    }
}

#[derive(Debug, Clone)]
pub(super) struct BenchConfig {
    pub(super) root: PathBuf,
    pub(super) report_path: PathBuf,
    pub(super) records: usize,
    pub(super) payload_bytes: usize,
    pub(super) tenants: usize,
    pub(super) samples: usize,
    pub(super) devices: LeafBlockTopology,
    pub(super) mount: String,
    pub(super) certify: bool,
    pub(super) candidate_codec: Option<CodecArm>,
    pub(super) host_exclusive: bool,
    pub(super) cache_protocol: String,
    pub(super) crc_kernel: Crc32KernelInfo,
    pub(super) implementation_status: String,
    pub(super) infrastructure_rejections: Vec<String>,
    pub(super) hdd_declaration: HddDeclaration,
}

impl BenchConfig {
    pub(super) fn from_env() -> Self {
        let root = canonical_directory("COGNIVIUM_AUTHORITY_BENCH_ROOT");
        reject_volatile(&root);
        let report_path = PathBuf::from(
            std::env::var_os("COGNIVIUM_AUTHORITY_BENCH_REPORT")
                .expect("new persistent benchmark report path required"),
        );
        let report_parent = report_path
            .parent()
            .expect("report parent required")
            .canonicalize()
            .unwrap();
        reject_volatile(&report_parent);
        assert!(!report_path.exists(), "benchmark report must be new");

        let crc_mode = optional("COGNIVIUM_AUTHORITY_CRC32_KERNEL")
            .unwrap_or_else(|| "auto".into())
            .parse::<Crc32Mode>()
            .unwrap();
        let crc_kernel = configure(crc_mode).unwrap();
        let certify = flag("COGNIVIUM_AUTHORITY_CERTIFY_PHYSICAL_HDD");
        let host_exclusive = flag("COGNIVIUM_AUTHORITY_HOST_EXCLUSIVE");
        let declared_cache = optional("COGNIVIUM_AUTHORITY_CACHE_PROTOCOL");
        let cache_protocol = declared_cache
            .clone()
            .unwrap_or_else(|| "warm after fixture generation; no cache eviction".into());
        let declared_devices = device_names();
        let devices = LeafBlockTopology::from_names(declared_devices.clone()).unwrap();
        let discovered = LeafBlockTopology::discover(&root);
        let hdd_declaration = HddDeclaration::from_env();
        let implementation_status = command(
            "git",
            &[
                "status",
                "--short",
                "--",
                "Cargo.toml",
                "Cargo.lock",
                "src/engine/authority",
                "src/engine/query",
                "crates/common",
                "crates/page-codec",
                "crates/storage-columnar",
                "crates/storage-local",
                "crates/testkit",
            ],
        )
        .unwrap();
        let mut infrastructure_rejections = PhysicalHddRequirements {
            host_exclusive,
            cache_protocol: declared_cache.as_deref(),
        }
        .rejections(&devices);
        match discovered {
            Ok(topology) if topology.names() == declared_devices => {}
            Ok(topology) => infrastructure_rejections.push(format!(
                "declared leaf devices {:?} differ from mount leaves {:?}",
                declared_devices,
                topology.names()
            )),
            Err(error) => {
                infrastructure_rejections.push(format!("mount leaf discovery failed: {error}"))
            }
        }
        infrastructure_rejections.extend(hdd_declaration.missing());
        if !implementation_status.is_empty() {
            infrastructure_rejections.push("relevant implementation tree is dirty".into());
        }
        let candidate_codec =
            optional("COGNIVIUM_AUTHORITY_CERTIFICATION_CODEC").map(|value| match value.as_str() {
                "raw" => CodecArm::Raw,
                "lz4_fast" => CodecArm::Lz4,
                "zstd_level1" => CodecArm::Zstd,
                _ => panic!("certification codec must be raw, lz4_fast or zstd_level1"),
            });
        if certify && candidate_codec.is_none() {
            infrastructure_rejections.push("physical certification requires one codec".into());
        }

        let mount = mount(&root);
        Self {
            root,
            report_path,
            records: bounded(
                "COGNIVIUM_AUTHORITY_RECORDS",
                DEFAULT_RECORDS,
                256,
                1_000_000,
            ),
            payload_bytes: bounded(
                "COGNIVIUM_AUTHORITY_PAYLOAD_BYTES",
                DEFAULT_PAYLOAD_BYTES,
                128,
                64 * 1024,
            ),
            tenants: bounded("COGNIVIUM_AUTHORITY_TENANTS", DEFAULT_TENANTS, 2, 256),
            samples: SAMPLES,
            devices,
            mount,
            certify,
            candidate_codec,
            host_exclusive,
            cache_protocol,
            crc_kernel,
            implementation_status,
            infrastructure_rejections,
            hdd_declaration,
        }
    }

    pub(super) fn validate_report_mount(&self) -> std::io::Result<()> {
        let parent = self
            .report_path
            .parent()
            .ok_or_else(|| std::io::Error::other("report parent missing"))?
            .canonicalize()?;
        if mount_major_minor(&self.root)? != mount_major_minor(&parent)? {
            return Err(std::io::Error::other(
                "data and report must use the same mounted filesystem",
            ));
        }
        Ok(())
    }

    pub(super) fn report(&self) -> Value {
        json!({
            "records":self.records,
            "payload_bytes":self.payload_bytes,
            "tenants":self.tenants,
            "target_tenants":["tenant-000", "tenant-001"],
            "row_group_rows":128,
            "decoded_row_group_cache_bytes":1,
            "samples":self.samples,
            "cache_protocol":self.cache_protocol,
        })
    }
}

fn canonical_directory(variable: &str) -> PathBuf {
    let path =
        PathBuf::from(std::env::var_os(variable).expect("persistent benchmark root required"));
    let path = path.canonicalize().unwrap();
    assert!(path.is_dir(), "benchmark root must be a directory");
    path
}

fn reject_volatile(path: &Path) {
    assert!(!path.starts_with("/tmp") && !path.starts_with("/dev/shm"));
    let kind = command("stat", &["-f", "--format=%T", path.to_str().unwrap()]).unwrap();
    assert!(!matches!(kind.as_str(), "tmpfs" | "ramfs"));
}

fn mount(path: &Path) -> String {
    command(
        "findmnt",
        &[
            "-T",
            path.to_str().unwrap(),
            "-n",
            "-o",
            "SOURCE,FSTYPE,TARGET,OPTIONS",
        ],
    )
    .unwrap()
}

fn mount_major_minor(path: &Path) -> std::io::Result<String> {
    command(
        "findmnt",
        &["-T", path.to_str().unwrap(), "-n", "-o", "MAJ:MIN"],
    )
}

fn device_names() -> BTreeSet<String> {
    optional("COGNIVIUM_AUTHORITY_BLOCK_DEVICES")
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn optional(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn flag(name: &str) -> bool {
    optional(name).is_some_and(|value| value == "1")
}

fn bounded(name: &str, default: usize, minimum: usize, maximum: usize) -> usize {
    let value = optional(name)
        .map(|value| {
            value
                .parse::<usize>()
                .expect("benchmark bound must be usize")
        })
        .unwrap_or(default);
    assert!(
        (minimum..=maximum).contains(&value),
        "{name} is out of range"
    );
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_identity_and_compression_are_stable() {
        assert_eq!(CodecArm::Raw.index(), 0);
        assert_eq!(CodecArm::Lz4.name(), "adaptive_lz4_fast");
        assert_eq!(
            CodecArm::Zstd.compression(),
            PayloadCompression::AdaptiveZstdLevel1
        );
    }

    #[test]
    fn incomplete_hdd_declaration_lists_every_missing_field() {
        let declaration = HddDeclaration {
            media_recording: None,
            rpm: None,
            controller: None,
            raid: None,
            write_cache: None,
            power_policy: None,
        };
        assert_eq!(declaration.missing().len(), 6);
    }
}
