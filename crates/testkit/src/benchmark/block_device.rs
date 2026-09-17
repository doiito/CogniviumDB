//! Linux leaf block-device evidence for opt-in persistent-media tests.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::command;

pub const KERNEL_SECTOR_BYTES: u64 = 512;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafBlockDevice {
    pub name: String,
    pub rotational: Option<bool>,
    pub model: Option<String>,
    pub logical_block_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafBlockTopology {
    pub mount_major_minor: Option<String>,
    pub devices: Vec<LeafBlockDevice>,
}

impl LeafBlockTopology {
    pub fn discover(path: &Path) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        {
            let path = path
                .to_str()
                .ok_or_else(|| io::Error::other("mount path is not UTF-8"))?;
            let major_minor = command("findmnt", &["-T", path, "-n", "-o", "MAJ:MIN"])?;
            Self::from_major_minor(
                &major_minor,
                Path::new("/sys/dev/block"),
                Path::new("/sys/class/block"),
            )
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = path;
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "leaf block-device evidence requires Linux sysfs",
            ))
        }
    }

    pub fn from_names(names: impl IntoIterator<Item = String>) -> io::Result<Self> {
        Self::inspect_names(names, Path::new("/sys/class/block"))
    }

    pub fn names(&self) -> BTreeSet<String> {
        self.devices
            .iter()
            .map(|device| device.name.clone())
            .collect()
    }

    pub fn canonical_digest(&self) -> io::Result<String> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(io::Error::other)?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    pub fn validate(&self) -> io::Result<()> {
        if let Some(major_minor) = &self.mount_major_minor {
            validate_major_minor(major_minor)?;
        }
        if self.devices.is_empty() || self.devices.len() > 64 {
            return Err(io::Error::other(
                "leaf block-device count is outside hard bounds",
            ));
        }
        let mut previous = None;
        for device in &self.devices {
            validate_device_name(&device.name)?;
            if previous.is_some_and(|name| name >= device.name.as_str()) {
                return Err(io::Error::other(
                    "leaf block devices are not strictly ordered",
                ));
            }
            if device.model.as_ref().is_some_and(|model| {
                model.is_empty()
                    || model.len() > 256
                    || model.trim() != model
                    || model.chars().any(char::is_control)
            }) {
                return Err(io::Error::other("leaf block-device model is invalid"));
            }
            if device
                .logical_block_bytes
                .is_some_and(|bytes| !(512..=65_536).contains(&bytes) || !bytes.is_power_of_two())
            {
                return Err(io::Error::other(
                    "leaf logical block size is outside hard bounds",
                ));
            }
            previous = Some(device.name.as_str());
        }
        Ok(())
    }

    fn from_major_minor(
        major_minor: &str,
        dev_block_root: &Path,
        class_block_root: &Path,
    ) -> io::Result<Self> {
        validate_major_minor(major_minor)?;
        let target = fs::canonicalize(dev_block_root.join(major_minor))?;
        let name = target
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("mount block device name is invalid"))?;
        let mut visiting = BTreeSet::new();
        let mut leaves = BTreeSet::new();
        collect_leaf_devices(name, class_block_root, &mut visiting, &mut leaves)?;
        if leaves.is_empty() {
            return Err(io::Error::other(
                "mount block device topology has no leaves",
            ));
        }
        let mut topology = Self::inspect_names(leaves, class_block_root)?;
        topology.mount_major_minor = Some(major_minor.to_owned());
        Ok(topology)
    }

    fn inspect_names(
        names: impl IntoIterator<Item = String>,
        class_block_root: &Path,
    ) -> io::Result<Self> {
        let names = names.into_iter().collect::<BTreeSet<_>>();
        let mut devices = Vec::with_capacity(names.len());
        for name in names {
            validate_device_name(&name)?;
            let root = class_block_root.join(&name);
            if !root.is_dir() {
                return Err(io::Error::other(format!(
                    "block device does not exist: {name}"
                )));
            }
            devices.push(LeafBlockDevice {
                rotational: read_optional_bool(root.join("queue/rotational"))?,
                logical_block_bytes: read_optional_u64(root.join("queue/logical_block_size"))?,
                model: block_model(&name, class_block_root)?,
                name,
            });
        }
        Ok(Self {
            mount_major_minor: None,
            devices,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BlockStat {
    pub reads_completed: u64,
    pub sectors_read: u64,
    pub read_millis: u64,
    pub writes_completed: u64,
    pub sectors_written: u64,
    pub write_millis: u64,
    pub io_millis: u64,
    pub weighted_io_millis: u64,
}

impl BlockStat {
    pub fn parse(text: &str) -> io::Result<Self> {
        let fields = text
            .split_whitespace()
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        if fields.len() < 11 {
            return Err(io::Error::other("block stat has fewer than 11 fields"));
        }
        Ok(Self {
            reads_completed: fields[0],
            sectors_read: fields[2],
            read_millis: fields[3],
            writes_completed: fields[4],
            sectors_written: fields[6],
            write_millis: fields[7],
            io_millis: fields[9],
            weighted_io_millis: fields[10],
        })
    }

    pub fn checked_delta(self, before: Self) -> io::Result<Self> {
        let sub = |after: u64, earlier: u64| {
            after
                .checked_sub(earlier)
                .ok_or_else(|| io::Error::other("block stat counter regressed"))
        };
        Ok(Self {
            reads_completed: sub(self.reads_completed, before.reads_completed)?,
            sectors_read: sub(self.sectors_read, before.sectors_read)?,
            read_millis: sub(self.read_millis, before.read_millis)?,
            writes_completed: sub(self.writes_completed, before.writes_completed)?,
            sectors_written: sub(self.sectors_written, before.sectors_written)?,
            write_millis: sub(self.write_millis, before.write_millis)?,
            io_millis: sub(self.io_millis, before.io_millis)?,
            weighted_io_millis: sub(self.weighted_io_millis, before.weighted_io_millis)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BlockStatSnapshot {
    pub stats: Vec<(String, BlockStat)>,
}

impl BlockStatSnapshot {
    pub fn capture(topology: &LeafBlockTopology) -> io::Result<Self> {
        let mut stats = Vec::with_capacity(topology.devices.len());
        for device in &topology.devices {
            let path = Path::new("/sys/class/block")
                .join(&device.name)
                .join("stat");
            stats.push((
                device.name.clone(),
                BlockStat::parse(&fs::read_to_string(path)?)?,
            ));
        }
        Ok(Self { stats })
    }

    pub fn checked_delta(&self, before: &Self) -> io::Result<Self> {
        if self.stats.len() != before.stats.len() {
            return Err(io::Error::other(
                "block device set changed during observation",
            ));
        }
        let mut stats = Vec::with_capacity(self.stats.len());
        for ((after_name, after), (before_name, earlier)) in self.stats.iter().zip(&before.stats) {
            if after_name != before_name {
                return Err(io::Error::other(
                    "block device order changed during observation",
                ));
            }
            stats.push((after_name.clone(), after.checked_delta(*earlier)?));
        }
        Ok(Self { stats })
    }

    pub fn sectors_read(&self) -> io::Result<u64> {
        checked_sum(self.stats.iter().map(|(_, stat)| stat.sectors_read))
    }

    pub fn sectors_written(&self) -> io::Result<u64> {
        checked_sum(self.stats.iter().map(|(_, stat)| stat.sectors_written))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PhysicalHddRequirements<'a> {
    pub host_exclusive: bool,
    pub cache_protocol: Option<&'a str>,
}

impl PhysicalHddRequirements<'_> {
    pub fn rejections(self, topology: &LeafBlockTopology) -> Vec<String> {
        let mut reasons = Vec::new();
        if topology.devices.is_empty() {
            reasons.push("physical certification requires leaf devices".into());
        }
        if topology.mount_major_minor.is_none() {
            reasons.push("physical certification requires a mount device identity".into());
        }
        if !self.host_exclusive {
            reasons.push("physical certification requires an exclusive host".into());
        }
        match self.cache_protocol {
            Some(protocol)
                if protocol.to_ascii_lowercase().contains("warm")
                    || protocol.to_ascii_lowercase().contains("cold") => {}
            Some(_) => reasons.push(
                "physical certification cache protocol must explicitly contain warm or cold".into(),
            ),
            None => {
                reasons.push("physical certification requires an explicit cache protocol".into())
            }
        }
        for device in &topology.devices {
            if device.rotational != Some(true) {
                reasons.push(format!(
                    "leaf device {} is not proven rotational",
                    device.name
                ));
            }
            match &device.model {
                Some(model) if !is_virtual_model(model) => {}
                Some(_) => reasons.push(format!(
                    "leaf device {} has a virtual or non-HDD model",
                    device.name
                )),
                None => reasons.push(format!("leaf device {} has no model", device.name)),
            }
        }
        reasons
    }
}

fn collect_leaf_devices(
    name: &str,
    class_block_root: &Path,
    visiting: &mut BTreeSet<String>,
    leaves: &mut BTreeSet<String>,
) -> io::Result<()> {
    validate_device_name(name)?;
    if class_block_root.join(name).join("partition").is_file() {
        let target = fs::canonicalize(class_block_root.join(name))?;
        let parent = target
            .parent()
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("partition parent device name is invalid"))?;
        validate_device_name(parent)?;
        if parent == name {
            return Err(io::Error::other("partition resolves to itself"));
        }
        return collect_leaf_devices(parent, class_block_root, visiting, leaves);
    }
    if !visiting.insert(name.to_owned()) {
        return Err(io::Error::other("block device graph contains a cycle"));
    }
    let slaves = class_block_root.join(name).join("slaves");
    let mut children = fs::read_dir(&slaves)?
        .map(|entry| {
            entry.and_then(|entry| {
                entry
                    .file_name()
                    .into_string()
                    .map_err(|_| io::Error::other("block slave name is not UTF-8"))
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    children.sort();
    if children.is_empty() {
        leaves.insert(name.to_owned());
    } else {
        for child in children {
            collect_leaf_devices(&child, class_block_root, visiting, leaves)?;
        }
    }
    visiting.remove(name);
    Ok(())
}

fn block_model(name: &str, class_block_root: &Path) -> io::Result<Option<String>> {
    let direct = read_optional_text(class_block_root.join(name).join("device/model"))?;
    if direct.is_some() {
        return Ok(direct);
    }
    let parent = fs::canonicalize(class_block_root.join(name))
        .ok()
        .and_then(|path| path.parent().map(Path::to_owned))
        .and_then(|path| path.file_name().map(|name| name.to_owned()))
        .and_then(|name| name.to_str().map(str::to_owned));
    match parent {
        Some(parent) if parent != name => {
            read_optional_text(class_block_root.join(parent).join("device/model"))
        }
        _ => Ok(None),
    }
}

fn read_optional_text(path: PathBuf) -> io::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(value) => {
            let value = value.trim();
            Ok((!value.is_empty()).then(|| value.to_owned()))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn read_optional_u64(path: PathBuf) -> io::Result<Option<u64>> {
    read_optional_text(path)?
        .map(|value| value.parse::<u64>().map_err(io::Error::other))
        .transpose()
}

fn read_optional_bool(path: PathBuf) -> io::Result<Option<bool>> {
    read_optional_text(path)?
        .map(|value| match value.as_str() {
            "0" => Ok(false),
            "1" => Ok(true),
            _ => Err(io::Error::other("rotational field must be zero or one")),
        })
        .transpose()
}

fn is_virtual_model(model: &str) -> bool {
    let model = model.to_ascii_lowercase();
    ["virtual", "qemu", "loop", "ram", "nvme"]
        .iter()
        .any(|marker| model.contains(marker))
}

fn validate_major_minor(value: &str) -> io::Result<()> {
    let mut parts = value.split(':');
    let valid = parts
        .next()
        .is_some_and(|part| !part.is_empty() && part.chars().all(|ch| ch.is_ascii_digit()))
        && parts
            .next()
            .is_some_and(|part| !part.is_empty() && part.chars().all(|ch| ch.is_ascii_digit()))
        && parts.next().is_none();
    if valid {
        Ok(())
    } else {
        Err(io::Error::other("mount major:minor is invalid"))
    }
}

fn validate_device_name(name: &str) -> io::Result<()> {
    if !name.is_empty()
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
    {
        Ok(())
    } else {
        Err(io::Error::other("block device name is invalid"))
    }
}

fn checked_sum(values: impl IntoIterator<Item = u64>) -> io::Result<u64> {
    values.into_iter().try_fold(0_u64, |total, value| {
        total
            .checked_add(value)
            .ok_or_else(|| io::Error::other("block stat total overflow"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device_fixture(class: &Path, name: &str, model: &str) {
        let root = class.join(name);
        fs::create_dir_all(root.join("slaves")).unwrap();
        fs::create_dir_all(root.join("queue")).unwrap();
        fs::create_dir_all(root.join("device")).unwrap();
        fs::write(root.join("queue/rotational"), "1\n").unwrap();
        fs::write(root.join("queue/logical_block_size"), "4096\n").unwrap();
        fs::write(root.join("device/model"), format!("{model}\n")).unwrap();
    }

    fn stat(base: u64) -> BlockStat {
        BlockStat {
            reads_completed: base,
            sectors_read: base + 1,
            read_millis: base + 2,
            writes_completed: base + 3,
            sectors_written: base + 4,
            write_millis: base + 5,
            io_millis: base + 6,
            weighted_io_millis: base + 7,
        }
    }

    #[test]
    fn stat_parser_and_snapshot_delta_are_checked() {
        assert_eq!(BlockStat::parse("1 9 2 3 4 8 5 6 0 7 8").unwrap(), stat(1));
        assert!(BlockStat::parse("1 2").is_err());
        assert!(BlockStat::parse("1 9 x 3 4 8 5 6 0 7 8").is_err());
        let before = BlockStatSnapshot {
            stats: vec![("sda".into(), stat(1))],
        };
        let after = BlockStatSnapshot {
            stats: vec![("sda".into(), stat(11))],
        };
        let delta = after.checked_delta(&before).unwrap();
        assert_eq!(delta.stats[0].1.reads_completed, 10);
        assert_eq!(delta.stats[0].1.weighted_io_millis, 10);
        assert_eq!(delta.sectors_read().unwrap(), 10);
        assert_eq!(delta.sectors_written().unwrap(), 10);
        assert!(before.checked_delta(&after).is_err());
        assert!(
            after
                .checked_delta(&BlockStatSnapshot {
                    stats: vec![("sdb".into(), stat(1))],
                })
                .is_err()
        );
    }

    #[test]
    fn requirements_reject_missing_virtual_and_nonrotational_evidence() {
        let topology = LeafBlockTopology {
            mount_major_minor: Some("8:1".into()),
            devices: vec![
                LeafBlockDevice {
                    name: "sda".into(),
                    rotational: Some(true),
                    model: Some("Virtual Disk".into()),
                    logical_block_bytes: Some(512),
                },
                LeafBlockDevice {
                    name: "sdb".into(),
                    rotational: Some(false),
                    model: None,
                    logical_block_bytes: None,
                },
            ],
        };
        let reasons = PhysicalHddRequirements {
            host_exclusive: false,
            cache_protocol: Some("unspecified"),
        }
        .rejections(&topology);
        assert_eq!(reasons.len(), 5);
        assert!(reasons.iter().any(|reason| reason.contains("exclusive")));
        assert!(reasons.iter().any(|reason| reason.contains("virtual")));
        assert!(
            reasons
                .iter()
                .any(|reason| reason.contains("not proven rotational"))
        );
        assert!(reasons.iter().any(|reason| reason.contains("no model")));
        assert_eq!(topology.canonical_digest().unwrap().len(), 64);
        let mut changed = topology.clone();
        changed.devices[0].model = Some("Physical HDD".into());
        assert_ne!(
            topology.canonical_digest().unwrap(),
            changed.canonical_digest().unwrap()
        );
    }

    #[cfg(unix)]
    #[test]
    fn topology_recurses_sorts_and_deduplicates_leaves() {
        use std::os::unix::fs::symlink;

        let fixture = tempfile::tempdir().unwrap();
        let class = fixture.path().join("class");
        let dev = fixture.path().join("dev");
        device_fixture(&class, "sdb", "Physical HDD B");
        device_fixture(&class, "sda", "Physical HDD A");
        for name in ["dm-0", "md0"] {
            fs::create_dir_all(class.join(name).join("slaves")).unwrap();
        }
        fs::create_dir(class.join("dm-0/slaves/sdb")).unwrap();
        fs::create_dir(class.join("dm-0/slaves/md0")).unwrap();
        fs::create_dir(class.join("md0/slaves/sda")).unwrap();
        fs::create_dir(class.join("md0/slaves/sdb")).unwrap();
        fs::create_dir_all(&dev).unwrap();
        symlink(class.join("dm-0"), dev.join("253:0")).unwrap();

        let topology = LeafBlockTopology::from_major_minor("253:0", &dev, &class).unwrap();
        assert_eq!(topology.mount_major_minor.as_deref(), Some("253:0"));
        assert_eq!(
            topology
                .devices
                .iter()
                .map(|device| device.name.as_str())
                .collect::<Vec<_>>(),
            ["sda", "sdb"]
        );
        assert!(
            PhysicalHddRequirements {
                host_exclusive: true,
                cache_protocol: Some("controlled cold cache"),
            }
            .rejections(&topology)
            .is_empty()
        );
    }

    #[test]
    fn topology_cycle_fails_closed() {
        let fixture = tempfile::tempdir().unwrap();
        let class = fixture.path();
        fs::create_dir_all(class.join("a/slaves/b")).unwrap();
        fs::create_dir_all(class.join("b/slaves/a")).unwrap();
        let mut visiting = BTreeSet::new();
        let mut leaves = BTreeSet::new();
        assert!(collect_leaf_devices("a", class, &mut visiting, &mut leaves).is_err());
        assert!(leaves.is_empty());
    }

    #[test]
    fn validators_are_strict_and_stable() {
        for valid in ["8:1", "259:17"] {
            validate_major_minor(valid).unwrap();
        }
        for invalid in ["", "8", "8:", ":1", "8:1:2", "../8:1"] {
            assert!(validate_major_minor(invalid).is_err());
        }
        for valid in ["sda", "dm-0", "md_1"] {
            validate_device_name(valid).unwrap();
        }
        for invalid in ["", "../sda", "sda/one", "sda one"] {
            assert!(validate_device_name(invalid).is_err());
        }
    }
}
