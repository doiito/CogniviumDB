#![forbid(unsafe_code)]

//! Algorithm-neutral adapter from shared-model segmented quantization to a
//! whole-corpus quantizer artifact suitable for resident candidate graphs.

mod adapter;
mod format;
mod set;
mod source;

pub use adapter::SegmentedWholeVectorQuantizer;

#[cfg(test)]
mod tests;
