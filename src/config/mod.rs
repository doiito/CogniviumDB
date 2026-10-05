//! Bounded, offline configuration documents shared by product entrypoints.

mod bounded_file;
pub(crate) mod learned_sparse;

pub use learned_sparse::{
    LEARNED_SPARSE_CONFIG_SCHEMA_VERSION, LearnedSparseConfigDocument,
    MAX_LEARNED_SPARSE_CONFIG_BYTES,
};
