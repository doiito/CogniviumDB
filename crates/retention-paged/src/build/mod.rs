mod locator_scratch_format;
mod locator_scratch_reader;
mod locator_scratch_writer;

pub use locator_scratch_format::{LocatorScratchConfig, LocatorScratchPlan, plan_locator_scratch};
pub use locator_scratch_reader::{
    LocatorScratchCursor, LocatorScratchReadLimits, LocatorScratchReadReceipt, LocatorScratchSource,
};
pub use locator_scratch_writer::LocatorScratchEmitter;

#[cfg(test)]
mod locator_scratch_format_tests;
#[cfg(test)]
mod locator_scratch_writer_tests;
