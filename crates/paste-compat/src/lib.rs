//! Narrow compatibility bridge for dependencies which still name the archived `paste` crate.
//!
//! The implementation is the maintained, independently audited `pastey` proc macro. Keep this
//! crate limited to the re-export so that replacing it with an upstream tokenizer release remains
//! mechanical.

#![forbid(unsafe_code)]

pub use pastey::paste;
