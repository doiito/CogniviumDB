use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{Digest, Result};
use cognivium_index_api::{
    ArtifactByteSource, ArtifactKey, ArtifactRangeFile, ArtifactRangeSnapshot,
};

use crate::file_source::{GovernedArtifactSource, VERIFY_WORKING_MEMORY_BYTES};
use crate::{LocalArtifactStore, memory};

#[derive(Debug)]
struct RangeOwner {
    _generation_guard: Arc<crate::generation_lock::GenerationProtection>,
    _memory: crate::memory::ArtifactLoadReservation,
}

impl LocalArtifactStore {
    pub(crate) fn open_range_snapshot(
        &self,
        key: &ArtifactKey,
        expected_manifest: &Digest,
    ) -> Result<ArtifactRangeSnapshot> {
        let context = self.io_context();
        let view = self.export_view(key, expected_manifest)?;
        let retained = memory::range_snapshot_charge(
            view.manifest_encoded_bytes,
            view.manifest.body.files.len(),
        )?;
        let peak = memory::range_open_peak_charge(
            view.manifest_encoded_bytes,
            view.manifest.body.files.len(),
            VERIFY_WORKING_MEMORY_BYTES,
        )?;
        let mut reservation = self.load_memory.reserve_range_snapshot(peak)?;
        let directory = self.generation_path(key)?;
        let mut sources = BTreeMap::new();
        for (name, metadata) in &view.manifest.body.files {
            let source = GovernedArtifactSource::open(
                &directory.join(name),
                metadata.bytes,
                self.device_io.clone(),
                context,
                self.range_read_metrics.clone(),
            )?;
            source.verify_digest(&metadata.digest)?;
            sources.insert(name.clone(), (metadata.clone(), source));
        }
        reservation.shrink_to(retained)?;
        let owner = Arc::new(RangeOwner {
            _generation_guard: view._generation_guard,
            _memory: reservation,
        });
        let files = sources
            .into_iter()
            .map(|(name, (metadata, source))| {
                let source: Arc<dyn ArtifactByteSource> =
                    Arc::new(source.with_owner(owner.clone()));
                (name, ArtifactRangeFile::new(metadata, source))
            })
            .collect();
        Ok(ArtifactRangeSnapshot::with_memory_owner(
            view.manifest,
            files,
            owner,
        ))
    }
}
