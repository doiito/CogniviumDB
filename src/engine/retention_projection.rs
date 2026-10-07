//! Durable authority to algorithm-neutral retention projection.
//!
//! This module owns only the typed snapshot boundary. Sorting, page building,
//! publication and runtime activation remain separate provider concerns.

pub(super) mod capture;
pub(super) mod catch_up;
pub(super) mod delta;
mod source;

#[cfg(test)]
mod capture_tests;
#[cfg(test)]
mod tests;
