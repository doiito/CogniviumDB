use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_index_api::Analyzer;
use cognivium_types::CommitSeq;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct DocumentKey {
    pub tenant: String,
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedDocument {
    pub length: u32,
    pub source_commit: CommitSeq,
    pub terms: BTreeMap<String, Vec<u32>>,
}

pub fn index_document(
    analyzer: &dyn Analyzer,
    text: &str,
    source_commit: CommitSeq,
    max_positions: u32,
) -> Result<IndexedDocument> {
    let tokens = analyzer.analyze(text)?;
    if tokens.len() > usize::try_from(max_positions).unwrap_or(usize::MAX) {
        return Err(StableError::new(
            "INDEX_BUILD_LIMIT",
            "document positions exceed configured limit",
        ));
    }
    let length = tokens
        .iter()
        .map(|token| token.position)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| StableError::new("INDEX_BUILD_LIMIT", "document length overflow"))?;
    let mut terms = BTreeMap::<String, Vec<u32>>::new();
    for token in tokens {
        terms.entry(token.term).or_default().push(token.position);
    }
    for positions in terms.values_mut() {
        positions.sort_unstable();
        positions.dedup();
    }
    Ok(IndexedDocument {
        length,
        source_commit,
        terms,
    })
}
