use cognivium_replication_local::{
    GenerationRepairExtentRequest, GenerationRepairExtentResponse, GenerationRepairExtentSource,
    LocalGenerationRepairExtentSource,
};

use super::*;

impl Database {
    /// Serves only the immutable generation bound to this managed replica
    /// database handle. A primary or ad-hoc read-only database cannot expose
    /// arbitrary files through the repair transport.
    pub(crate) fn open_current_repair_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> Result<GenerationRepairExtentResponse> {
        request.validate().map_err(replication_error)?;
        let root_lease = self._managed_replica.as_ref().ok_or_else(|| {
            Error::InvalidInput("repair extents require a managed read-only replica service".into())
        })?;
        let generation_name = self
            .config
            .data_dir
            .parent()
            .and_then(|path| path.file_name())
            .and_then(|name| name.to_str())
            .ok_or_else(|| corrupt_message("managed replica generation path is invalid"))?;
        let source = LocalGenerationRepairExtentSource::new(
            root_lease.root(),
            generation_name,
            request.identity.source.clone(),
            self.resource_governor.device_io().clone(),
            self.config.replication,
        )
        .map_err(replication_error)?;
        source.open_extent(request).map_err(replication_error)
    }
}
