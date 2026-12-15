use std::io;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Deadline, Result, SharedMemoryBudget};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_envelope_immutable::EncryptedReader;
use cognivium_index_api::{ArtifactByteSource, ArtifactRangeReuse, ArtifactSourceUsage};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use super::{EncryptedArtifactFileExpectation, encrypted_error};
use crate::file_source::GovernedArtifactSource;
use crate::range_metrics::ArtifactRangeReadMetrics;

/// Logical plaintext range view over one fully preflighted encrypted artifact.
#[derive(Debug)]
pub struct EncryptedArtifactByteSource {
    physical: Arc<GovernedArtifactSource>,
    reader: EncryptedReader<Arc<GovernedArtifactSource>>,
    _owner: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
    workspace_lease: Option<super::workspace_plan::resources::ReadLease>,
}

impl EncryptedArtifactByteSource {
    pub fn open(
        path: &Path,
        governor: DeviceIoGovernor,
        fallback_context: IoContext,
        expected: EncryptedArtifactFileExpectation<'_>,
        provider: &dyn KeyProvider,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        Self::open_with_metrics(
            path,
            governor,
            fallback_context,
            ArtifactRangeReadMetrics::default(),
            expected,
            provider,
            memory,
        )
    }

    pub(crate) fn open_with_metrics(
        path: &Path,
        governor: DeviceIoGovernor,
        fallback_context: IoContext,
        metrics: ArtifactRangeReadMetrics,
        expected: EncryptedArtifactFileExpectation<'_>,
        provider: &dyn KeyProvider,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        Self::open_with_metrics_inner(
            path,
            governor,
            fallback_context,
            metrics,
            expected,
            provider,
            memory,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_metrics_until(
        path: &Path,
        governor: DeviceIoGovernor,
        fallback_context: IoContext,
        metrics: ArtifactRangeReadMetrics,
        expected: EncryptedArtifactFileExpectation<'_>,
        provider: &dyn KeyProvider,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::open_with_metrics_inner(
            path,
            governor,
            fallback_context,
            metrics,
            expected,
            provider,
            memory,
            Some(deadline),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_with_metrics_inner(
        path: &Path,
        governor: DeviceIoGovernor,
        fallback_context: IoContext,
        metrics: ArtifactRangeReadMetrics,
        expected: EncryptedArtifactFileExpectation<'_>,
        provider: &dyn KeyProvider,
        memory: &SharedMemoryBudget,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        let physical = Arc::new(match deadline {
            Some(deadline) => GovernedArtifactSource::open_until(
                path,
                expected.physical.physical_bytes,
                governor,
                fallback_context,
                metrics,
                deadline,
            ),
            None => GovernedArtifactSource::open(
                path,
                expected.physical.physical_bytes,
                governor,
                fallback_context,
                metrics,
            ),
        }?);
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let reader = match EncryptedReader::open(
            physical.clone(),
            provider,
            &expected.physical.key_id,
            expected.identity(),
            expected.physical.immutable_binding(),
            expected.logical.bytes,
            memory,
        ) {
            Ok(reader) => reader,
            Err(error) => {
                if let Some(deadline) = deadline {
                    deadline.check()?;
                }
                return Err(encrypted_error(error));
            }
        };
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        physical.finish_bounded_open();
        Ok(Self {
            physical,
            reader,
            _owner: None,
            workspace_lease: None,
        })
    }

    pub(super) fn with_owner<T>(mut self, owner: Arc<T>) -> Self
    where
        T: std::fmt::Debug + Send + Sync + 'static,
    {
        self._owner = Some(owner);
        self
    }

    pub(super) fn with_workspace_lease(
        mut self,
        lease: super::workspace_plan::resources::ReadLease,
    ) -> Self {
        self.workspace_lease = Some(lease);
        self
    }
}

impl ArtifactByteSource for EncryptedArtifactByteSource {
    fn range_reuse(&self) -> Option<&dyn ArtifactRangeReuse> {
        (self._owner.is_some() && self.physical.has_stamp()).then_some(self)
    }

    fn len(&self) -> u64 {
        self.reader.len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let _read = self
            .workspace_lease
            .as_ref()
            .map(|lease| lease.read())
            .transpose()?;
        self.reader.read_exact_at(offset, output)
    }

    fn backend_name(&self) -> &'static str {
        "encrypted-artifact-positioned"
    }

    fn usage(&self) -> ArtifactSourceUsage {
        ArtifactByteSource::usage(self.physical.as_ref())
    }
}

impl ArtifactRangeReuse for EncryptedArtifactByteSource {
    fn entry_capacity(&self, maximum_range: usize) -> Option<usize> {
        self.range_reuse()?;
        EncryptedReader::<Arc<GovernedArtifactSource>>::capture_capacity(maximum_range)
    }

    fn capture(&self, offset: u64, output: &mut [u8], entry: &mut [u8]) -> io::Result<usize> {
        self.range_reuse().ok_or(io::ErrorKind::Unsupported)?;
        let _read = self
            .workspace_lease
            .as_ref()
            .map(|lease| lease.read())
            .transpose()?;
        self.reader.capture_at(offset, output, entry)
    }

    fn replay(
        &self,
        offset: u64,
        output: &mut [u8],
        entry: &[u8],
        deadline: Deadline,
    ) -> io::Result<()> {
        let result = (|| {
            self.range_reuse().ok_or(io::ErrorKind::Unsupported)?;
            let _read = self
                .workspace_lease
                .as_ref()
                .map(|lease| lease.read())
                .transpose()?;
            self.physical.check_replay(deadline)?;
            self.reader.replay_at(offset, output, entry)
        })();
        if result.is_err() {
            output.fill(0);
        }
        result
    }
}
