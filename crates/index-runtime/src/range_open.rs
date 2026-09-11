use std::sync::Arc;
use std::sync::atomic::Ordering;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactOpenMode, ArtifactRangeSnapshot, IndexDescriptor, IndexProvider, MutableIndex,
};

use crate::{IndexMemoryRuntime, governed};

impl IndexMemoryRuntime {
    pub fn open_range(
        &self,
        provider: &dyn IndexProvider,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Arc<dyn MutableIndex>> {
        if provider.artifact_open_mode() != ArtifactOpenMode::VerifiedRange {
            return Err(StableError::new(
                "INDEX_ARTIFACT_OPEN_MODE",
                "eager provider cannot be opened from a range artifact snapshot",
            ));
        }
        let plan = provider
            .open_range_memory(&descriptor, normalized_config, &artifact)?
            .validate()?;
        let mut reservation = self.reserve(plan)?;
        let index = provider.open_range(descriptor, normalized_config, artifact)?;
        let actual = index.resident_memory_bytes()?;
        governed::validate_actual(plan, actual).inspect_err(|_| {
            self.contract_violation();
        })?;
        governed::shrink_to_actual(&mut reservation, actual)?;
        self.counters
            .open_admissions
            .fetch_add(1, Ordering::Relaxed);
        Ok(governed::wrap(index, reservation, self.clone()))
    }
}
