#![forbid(unsafe_code)]

mod config;
mod document;
mod query;

pub use config::{Bm25Config, analyzer_id, parse_config};
pub use document::{DocumentKey, IndexedDocument, index_document};
pub use query::{
    bm25_term_score, candidate_keys, matches_phrase, normalize_query_terms, sort_ranked,
};
