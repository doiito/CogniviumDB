//! Bounded sequential recovery packs with immutable durable publication.
#![forbid(unsafe_code)]

mod config;
mod files;
mod format;
mod model;
mod reader;
mod reclaim;
mod writer;

pub use config::{PackCompression, RecoveryPackConfig};
#[cfg(any(test, feature = "fault-injection"))]
pub use model::{FaultAction, FaultController, FaultPoint};
pub use model::{PackDescriptor, PackInspection, PublishedPack, ReclaimReport};
pub use reader::{verify, visit};
pub use reclaim::reconcile;
pub use writer::publish;
#[cfg(any(test, feature = "fault-injection"))]
pub use writer::publish_with_faults;

#[cfg(test)]
mod tests;
