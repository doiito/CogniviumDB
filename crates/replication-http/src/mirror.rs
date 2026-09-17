use cognivium_common::StableError;
use cognivium_replication_api::{ReplicationBatch, ResumablePackageSink};
use thiserror::Error;

use crate::{ReplicationHttpClient, ReplicationHttpError};

#[derive(Debug, Error)]
pub enum ReplicationMirrorError {
    #[error(transparent)]
    Http(#[from] ReplicationHttpError),
    #[error("replication package sink failed: {0}")]
    Sink(#[source] StableError),
}

impl ReplicationMirrorError {
    pub fn retryable(&self) -> bool {
        match self {
            Self::Http(error) => error.retryable(),
            Self::Sink(error) => error.retryable,
        }
    }

    pub fn sink_error(&self) -> Option<&StableError> {
        match self {
            Self::Sink(error) => Some(error),
            Self::Http(_) => None,
        }
    }
}

impl ReplicationHttpClient {
    /// Downloads and durably publishes the next contiguous package.
    ///
    /// A reopened sink may return already verified pages. Only the remaining
    /// pages are requested, and success is returned only after publication.
    pub async fn mirror_next(
        &self,
        sink: &dyn ResumablePackageSink,
        after_commit_seq: u64,
    ) -> Result<Option<ReplicationBatch>, ReplicationMirrorError> {
        let Some(batch) = self.next_batch(after_commit_seq).await? else {
            return Ok(None);
        };
        self.mirror_batch(sink, &batch).await?;
        Ok(Some(batch))
    }

    /// Downloads and durably publishes an already admitted manifest.
    ///
    /// Callers may inspect the complete manifest for aggregate resource limits
    /// before starting any page transfer. Protocol and page validation remain
    /// owned by this client and the supplied resumable sink.
    pub async fn mirror_batch(
        &self,
        sink: &dyn ResumablePackageSink,
        batch: &ReplicationBatch,
    ) -> Result<(), ReplicationMirrorError> {
        batch.validate().map_err(ReplicationMirrorError::Sink)?;
        let mut writer = sink
            .begin_resumable(batch)
            .map_err(ReplicationMirrorError::Sink)?;
        let verified = usize::try_from(writer.verified_pages()).map_err(|_| {
            ReplicationMirrorError::Sink(StableError::new(
                "REPLICATION_SINK_PROGRESS",
                "replication sink progress exceeds the local address space",
            ))
        })?;
        if verified > batch.pages.len() {
            return Err(ReplicationMirrorError::Sink(StableError::new(
                "REPLICATION_SINK_PROGRESS",
                "replication sink progress exceeds the manifest page count",
            )));
        }
        for descriptor in &batch.pages[verified..] {
            let encoded = self.page(batch, descriptor.ordinal).await?;
            writer
                .write_page(&encoded.descriptor, &encoded.bytes)
                .map_err(ReplicationMirrorError::Sink)?;
        }
        writer.finish().map_err(ReplicationMirrorError::Sink)?;
        Ok(())
    }
}
