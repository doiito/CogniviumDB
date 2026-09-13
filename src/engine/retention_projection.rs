//! Durable authority to paged-retention projection.
//!
//! This module owns only the typed snapshot boundary. Sorting, page building,
//! publication and runtime activation remain separate provider concerns.

pub(super) mod profile;
mod source;

#[cfg(test)]
mod tests;
