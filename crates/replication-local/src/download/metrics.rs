use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum DownloadStage {
    DecodeAndCrc,
    PayloadAppend,
    PayloadSync,
    LedgerEncode,
    LedgerCreate,
    LedgerWrite,
    LedgerSync,
    LedgerReplace,
    RecoveryVerify,
    FinalPayloadSync,
    FinalRename,
    StageDirectorySync,
    PackagesDirectorySync,
    DownloadsDirectorySync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadStageEvent {
    pub stage: DownloadStage,
    pub elapsed_nanos: u64,
    pub bytes: u64,
    pub success: bool,
}

pub trait DownloadObserver: Send + Sync + fmt::Debug {
    fn record(&self, event: DownloadStageEvent);
}

#[derive(Clone, Default)]
pub(super) enum DownloadInstrumentation {
    #[default]
    Disabled,
    Observed(Arc<dyn DownloadObserver>),
}

impl fmt::Debug for DownloadInstrumentation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => formatter.write_str("Disabled"),
            Self::Observed(_) => formatter.write_str("Observed(..)"),
        }
    }
}

impl DownloadInstrumentation {
    pub(super) const fn disabled() -> Self {
        Self::Disabled
    }

    pub(super) fn observed(observer: Arc<dyn DownloadObserver>) -> Self {
        Self::Observed(observer)
    }

    pub(super) fn measure<T>(
        &self,
        stage: DownloadStage,
        bytes: u64,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let Self::Observed(observer) = self else {
            return operation();
        };
        let started = Instant::now();
        let result = operation();
        let event = DownloadStageEvent {
            stage,
            elapsed_nanos: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            bytes,
            success: result.is_ok(),
        };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            observer.record(event);
        }));
        result
    }
}
