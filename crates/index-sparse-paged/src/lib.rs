//! Paged learned-sparse artifact primitives.
#![forbid(unsafe_code)]

mod artifact_build;
mod posting_page;
mod posting_reader;
mod source_io;
mod term_directory;

pub use artifact_build::{
    BufferedPostingArtifact, PostingArtifactBuildLimits, TermPostingList,
    build_buffered_posting_artifact,
};
pub use posting_page::{
    DecodedPostingPage, PagedWeightedPosting, PostingPageIdentity, PostingPageLimits,
    decode_posting_page, encode_posting_page, posting_page_chain_crc,
};
pub use posting_reader::{PostingExtentReadLimits, PostingExtentReader};
pub use source_io::PagedSparseReadBudget;
pub use term_directory::{
    PostingExtent, TermDirectory, TermDirectoryEntry, TermDirectoryLimits, TermKey,
    build_term_directory,
};
