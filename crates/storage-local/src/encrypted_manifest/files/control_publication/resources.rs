//! Original-account resources for a bounded sequence of retirement phases.
#[cfg(test)]
mod tests;
use super::*;

pub(in crate::encrypted_manifest::files) struct ControlWork {
    pub(super) payload: MemoryReservation,
    pub(super) paths: MemoryReservation,
    pub(super) seal: stream::SealWorkspace,
    pub(super) payload_capacity: usize,
}

pub(in crate::encrypted_manifest::files) struct ControlPhaseFees {
    pub(super) control: resident_control::PendingControlVersion,
    pub(super) metadata: Arc<crate::read_view::MetadataOwner>,
    pub(super) slot: FileBytes,
    pub(super) head: FileBytes,
}

pub(in crate::encrypted_manifest::files) struct PrepaidControlResources {
    pub(in crate::encrypted_manifest::files) keys: Option<Box<ControlKeys>>,
    pub(in crate::encrypted_manifest::files) work: ControlWork,
    pub(in crate::encrypted_manifest::files) phase: ControlPhaseFees,
}

impl ControlWork {
    pub(in crate::encrypted_manifest::files) fn new(
        directory: &Path,
        config: &LocalStorageConfig,
        memory: &SharedMemoryBudget,
        key_bytes: usize,
        payload_capacity: usize,
    ) -> Result<Self> {
        if payload_capacity == 0 || payload_capacity > config.max_manifest_bytes {
            return Err(limit());
        }
        let head_capacity = head::MAX_FILE_BYTES
            .checked_add(8 * std::mem::size_of::<usize>())
            .ok_or_else(limit)?;
        let bytes = stream::maximum_sealed_file_bytes(payload_capacity)?
            .checked_add(payload_capacity.max(head_capacity))
            .ok_or_else(limit)?;
        let payload = reserve_memory(memory, bytes)?;
        let paths = reserve_memory(memory, path_bytes(directory, key_bytes)?)?;
        let seal = stream::SealWorkspace::new(memory)?;
        Ok(Self {
            payload,
            paths,
            seal,
            payload_capacity,
        })
    }
}

impl super::super::DetachedEncryptedManifestFiles {
    pub(in crate::encrypted_manifest::files) fn prepay_control_phase(
        &self,
        logical: &crate::manifest::Manifest,
        memory: &SharedMemoryBudget,
    ) -> Result<ControlPhaseFees> {
        if !self.physical_metrics.shares_account(memory) {
            return Err(corrupt());
        }
        Ok(ControlPhaseFees {
            control: self.control.successor()?,
            metadata: crate::read_view::MetadataOwner::reserve(logical, memory)?,
            slot: self.physical_metrics.track_file()?,
            head: self.physical_metrics.track_file()?,
        })
    }
}

pub(super) fn path_bytes(directory: &Path, key_bytes: usize) -> Result<usize> {
    directory
        .as_os_str()
        .len()
        .checked_add(65)
        .and_then(|n| n.checked_mul(4))
        .and_then(|n| n.checked_add(128 + 5 * 4 * std::mem::size_of::<usize>()))
        .and_then(|n| n.checked_add(key_bytes))
        .ok_or_else(limit)
}
