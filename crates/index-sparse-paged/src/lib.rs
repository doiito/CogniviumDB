//! Paged learned-sparse artifact primitives.
#![forbid(unsafe_code)]

mod artifact_build;
mod artifact_meta;
mod complete_artifact;
mod config;
mod document_directory;
mod external;
mod memory;
mod mutable_index;
mod posting_page;
mod posting_reader;
mod provider;
mod query;
mod query_memory;
mod range_reuse;
mod raw_crc;
mod semantic_scrub;
mod source_io;
mod term_directory;

pub use artifact_build::{
    BufferedPostingArtifact, PostingArtifactBuildLimits, TermPostingList,
    build_buffered_posting_artifact,
};
pub use artifact_meta::{
    PAGED_SPARSE_FORMAT, SparseArtifactFile, SparseArtifactMeta, SparseArtifactMetaLimits,
    decode_sparse_artifact_meta, encode_sparse_artifact_meta,
};
pub use complete_artifact::{
    BufferedSparseArtifact, BufferedSparseArtifactLimits, build_buffered_sparse_artifact,
    canonical_sparse_embedding_digest,
};
pub use config::{PagedSparseConfig, SparseExternalBuildConfig};
pub use document_directory::{
    DocumentDirectory, DocumentDirectoryEntry, DocumentDirectoryLimits, build_document_directory,
};
pub use mutable_index::{PagedSparseIndex, SparseDeltaLimits, SparseOverlayStatistics};
pub use posting_page::{
    DecodedPostingPage, PagedWeightedPosting, PostingPageIdentity, PostingPageLimits,
    decode_posting_page, encode_posting_page, posting_page_chain_crc,
};
pub use posting_reader::{PostingExtentReadLimits, PostingExtentReader};
pub use provider::{PagedSparseIndexProvider, PagedSparseResources};
pub use query::{
    PagedSparseBase, PagedSparseQueryLimits, SPARSE_DOCUMENTS_FILE, SPARSE_META_FILE,
    SPARSE_POSTINGS_FILE, SPARSE_TERMS_FILE, SparseArtifactSources,
};
pub use query_memory::{PagedSparseQueryMemory, PagedSparseQueryMemorySnapshot};
pub use source_io::PagedSparseReadBudget;
pub use term_directory::{
    PostingExtent, TermDirectory, TermDirectoryEntry, TermDirectoryLimits, TermKey,
    build_term_directory,
};

#[cfg(test)]
mod provider_tests;
