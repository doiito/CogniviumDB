//! Synchronization of the owned current prefix before immutable publication.
use super::*;

impl CurrentSegmentWriter {
    pub(super) fn synchronize_before_rotation(&self, io: WalIo<'_>) -> Result<()> {
        // A valid cached sync never bypasses the original absolute endpoint.
        // The caller has already checked the active writer and its fence.
        io.check().map_err(at(Stage::CurrentSync))?;
        if self.prefix_synced {
            return Ok(());
        }
        io.metadata(|| self.file.sync_all())
            .map_err(at(Stage::CurrentSync))?;
        io.metadata(|| self.witness_file.sync_all())
            .map_err(at(Stage::CurrentWitnessSync))
    }
}
