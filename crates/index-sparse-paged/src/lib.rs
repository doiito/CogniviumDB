//! Paged learned-sparse artifact primitives.
#![forbid(unsafe_code)]

mod posting_page;

pub use posting_page::{
    DecodedPostingPage, PagedWeightedPosting, PostingPageIdentity, PostingPageLimits,
    decode_posting_page, encode_posting_page, posting_page_chain_crc,
};
