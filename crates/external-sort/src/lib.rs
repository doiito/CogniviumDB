#![forbid(unsafe_code)]

//! Format-stable, resource-governed external sorting foundations.
//!
//! Business domains own key/value encoding and duplicate semantics. This
//! crate owns checked planning, scratch integrity and bounded merge mechanics.

mod admission;
mod block_format;
mod buffer;
mod codec_runtime;
mod faults;
mod format;
mod merge;
mod namespace;
mod plan;
mod protection;
mod record;
mod resident;
mod run_block;
mod run_codec;
mod telemetry;
mod workspace;

pub use admission::{ExternalSortAdmissionPlan, ExternalSortRuntimeAdmission};
pub use faults::FaultPoint;
#[cfg(any(test, feature = "fault-injection"))]
pub use faults::{FaultAction, FaultController};
pub use format::{RunReader, RunWriter, StreamingRunWriter, raw_run_file_bytes};
pub use namespace::{ScratchLimits, ScratchReconcileReport, ScratchRoot};
pub use plan::{DuplicatePolicy, ScratchRunDurability, SortPlan, SortPolicy, SourceShape};
pub use protection::ScratchEncryption;
pub use record::SortRecord;
pub use resident::{ResidentSortedOutput, ResidentSorter};
pub use run_block::{
    DecodedRunFrame, EncodedRunFrame, RUN_BLOCK_FORMAT_VERSION, RUN_BLOCK_HEADER_BYTES,
    RunBlockDecoder, RunBlockDescriptor, RunBlockEncoder,
};
pub use run_codec::{
    EncodedRunBlock, ExternalSortCodecStats, RunCodecDecoder, RunCodecEncoder, RunCodecKey,
    RunCompression,
};
pub use telemetry::{ExternalSortIoStats, ExternalSortIoTelemetry};
pub use workspace::{
    ExternalSorter, SharedSortedOutput, SharedSortedOutputIterator, SortedOutput,
    SortedOutputIterator, SortedRecordMapper, SortedRecordVisitor, TransformSink,
};

use cognivium_common::StableError;

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_INVALID", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_LIMIT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_CORRUPT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    let mut error = StableError::new("EXTERNAL_SORT_IO", error.to_string());
    error.retryable = true;
    error
}

fn busy(message: impl Into<String>) -> StableError {
    let mut error = StableError::new("EXTERNAL_SORT_BUSY", message);
    error.retryable = true;
    error
}
