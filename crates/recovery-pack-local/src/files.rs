use crate::{RecoveryPackConfig, format::corrupt};
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::path::{Path, PathBuf};

pub fn prepare(
    directory: &Path,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: Option<&crate::RecoveryPackNamespaceCounters>,
) -> Result<(crate::namespace::Inventory, bool)> {
    let created = if crate::namespace::path_exists(directory, governor, context, counters)? {
        false
    } else {
        let parent = directory
            .parent()
            .ok_or_else(|| corrupt("recovery directory has no parent"))?;
        crate::namespace::ensure_directory(parent, governor, context, counters)?;
        crate::namespace::create_directory(directory, governor, context, counters)?;
        sync_directory(parent, governor, context, counters)?;
        true
    };
    crate::namespace::ensure_directory(directory, governor, context, counters)?;
    Ok((
        crate::namespace::inventory(directory, config, governor, context, counters)?,
        created,
    ))
}

pub fn pack_name(id: u64) -> String {
    format!("PACK-{id:020}.cvpack")
}
pub fn parse_pack_name(name: &str) -> Option<u64> {
    let value = name.strip_prefix("PACK-")?.strip_suffix(".cvpack")?;
    let id = value.parse().ok()?;
    (id > 0 && name == pack_name(id)).then_some(id)
}
pub fn temporary_name(id: u64) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |v| v.as_nanos());
    format!(".PACK-{id:020}.tmp-{}-{nanos}", std::process::id())
}
pub(crate) fn is_temporary(name: &str) -> bool {
    name.strip_prefix(".PACK-")
        .and_then(|v| v.split_once(".tmp-"))
        .is_some_and(|(id, tail)| {
            id.len() == 20
                && id.bytes().all(|b| b.is_ascii_digit())
                && !tail.is_empty()
                && tail.bytes().all(|b| b.is_ascii_digit() || b == b'-')
        })
}
pub fn descriptor_path(directory: &Path, name: &str) -> Result<PathBuf> {
    parse_pack_name(name).ok_or_else(|| corrupt("noncanonical recovery pack name"))?;
    Ok(directory.join(name))
}
pub fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: Option<&crate::RecoveryPackNamespaceCounters>,
) -> Result<()> {
    crate::namespace::sync_directory(path, governor, context, counters)
}
