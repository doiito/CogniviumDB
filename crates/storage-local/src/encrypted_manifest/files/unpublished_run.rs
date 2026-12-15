//! Exact owned-output cleanup before any Control pointer publication.
use super::*;
use crate::manifest::FileRole;

pub(super) struct UnpublishedRun<'a> {
    pub origin: &'a Arc<PhysicalMetrics>,
    pub parent: Option<[u8; 32]>,
    pub generation: u64,
    pub manifest: &'a EncryptedManifest,
    pub run_index: usize,
    pub physical_bytes: u64,
}

impl EncryptedManifestFiles<'_> {
    pub(super) fn discard_unpublished_run(
        &mut self,
        output: UnpublishedRun<'_>,
        before_directory_sync: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if !Arc::ptr_eq(output.origin, &self.physical_metrics)
            || output.parent != self.control_parent()
            || self
                .head
                .as_ref()
                .and_then(|head| head.generation.checked_add(1))
                != Some(output.generation)
            || output.manifest.generation != output.generation
        {
            return Err(corrupt());
        }
        let run = output
            .manifest
            .logical
            .runs
            .get(output.run_index)
            .ok_or_else(corrupt)?;
        let index = output
            .manifest
            .logical
            .bases
            .len()
            .checked_add(output.run_index)
            .ok_or_else(limit)?;
        let physical = output.manifest.physical.get(index).ok_or_else(corrupt)?;
        let name = run.file.name.as_str();
        let generation = name
            .strip_prefix("RUN-")
            .and_then(|name| name.strip_suffix("-0000.cvdelta.enc"));
        if generation.is_none_or(|value| {
            value.len() != 20 || value.parse::<u64>().ok() != Some(output.generation)
        }) || run.file.role != FileRole::DeltaRun
            || physical.file_id != run.file.file_id
            || physical.generation != output.generation
            || physical.physical_bytes != output.physical_bytes
        {
            return Err(corrupt());
        }
        let path_bytes = self
            .directory
            .as_os_str()
            .len()
            .checked_add(name.len())
            .and_then(|bytes| bytes.checked_add(1))
            .ok_or_else(limit)?;
        let _memory = reserve_memory(
            self.memory,
            path_bytes
                .checked_add(4 * std::mem::size_of::<usize>())
                .ok_or_else(limit)?,
        )?;
        let mut path = PathBuf::with_capacity(path_bytes);
        path.push(&self.directory);
        path.push(name);
        let context = IoContext::maintenance();
        let metadata = metadata_io::symlink_metadata(&path, self.governor, context)?;
        if !metadata.file_type().is_file() || metadata.len() != output.physical_bytes {
            return Err(corrupt());
        }
        metadata_io::remove_file(&path, self.governor, context)?;
        self.physical_metrics
            .remove_known_file(output.physical_bytes);
        before_directory_sync()?;
        metadata_io::sync_directory(&self.directory, self.governor, context)
    }
}
