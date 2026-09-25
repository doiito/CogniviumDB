#![forbid(unsafe_code)]

//! Portable FP16, BF16 and segment SQ8 vector quantizers.

mod codec;
mod float16;
mod math;
mod scalar;

pub use scalar::{PortableBf16, PortableFp16, PortableSq8};

#[cfg(test)]
mod tests;
