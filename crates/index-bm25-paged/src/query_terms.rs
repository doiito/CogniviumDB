use std::collections::BTreeMap;

use cognivium_index_api::FullTextMode;
use cognivium_index_bm25_core::{DocumentKey, matches_phrase};
use cognivium_types::CommitSeq;

/// A decoded record never escapes a query or scrub. Frequency is also
/// available when decoding validated the positions without retaining them.
#[derive(Debug)]
pub(crate) struct DecodedPosting {
    pub document_id: String,
    pub source_commit: CommitSeq,
    pub hit: TermHit,
}

#[derive(Debug)]
pub(crate) struct TermHit {
    pub document_length: u32,
    pub frequency: usize,
    pub positions: Vec<u32>,
}

impl TermHit {
    pub fn from_memory(document_length: u32, positions: &[u32], retain_positions: bool) -> Self {
        Self {
            document_length,
            frequency: positions.len(),
            positions: if retain_positions {
                positions.to_vec()
            } else {
                Vec::new()
            },
        }
    }
}

pub(crate) enum QueryTerms {
    Frequencies(Vec<BTreeMap<DocumentKey, usize>>),
    Phrase(Vec<BTreeMap<DocumentKey, Vec<u32>>>),
}

impl QueryTerms {
    pub fn new(mode: FullTextMode, count: usize) -> Self {
        match mode {
            FullTextMode::Phrase => Self::Phrase(Vec::with_capacity(count)),
            FullTextMode::Any | FullTextMode::All => Self::Frequencies(Vec::with_capacity(count)),
        }
    }

    pub fn push(&mut self, postings: BTreeMap<DocumentKey, TermHit>, candidates: &mut Candidates) {
        match self {
            Self::Frequencies(terms) => {
                terms.push(candidates.record(postings, |hit| hit.frequency))
            }
            Self::Phrase(terms) => terms.push(candidates.record(postings, |hit| hit.positions)),
        }
    }

    // Iterate in normalized query order, including repeated phrase terms.
    pub fn score(
        &self,
        key: &DocumentKey,
        contribution: impl Fn(usize, usize) -> f32,
    ) -> Option<f32> {
        let mut score = 0.0;
        match self {
            Self::Frequencies(terms) => {
                for term in terms {
                    if let Some(&frequency) = term.get(key) {
                        score += contribution(term.len(), frequency);
                    }
                }
            }
            Self::Phrase(terms) => {
                if !matches_phrase(key, terms) {
                    return None;
                }
                for term in terms {
                    if let Some(positions) = term.get(key) {
                        score += contribution(term.len(), positions.len());
                    }
                }
            }
        }
        Some(score)
    }
}

#[derive(Default)]
pub(crate) struct Candidates {
    // One contribution per document per term, including repeated phrase terms.
    documents: BTreeMap<DocumentKey, (u32, usize)>,
}

impl Candidates {
    fn record<T>(
        &mut self,
        postings: BTreeMap<DocumentKey, TermHit>,
        value: impl Fn(TermHit) -> T,
    ) -> BTreeMap<DocumentKey, T> {
        let mut term = BTreeMap::new();
        for (key, hit) in postings {
            let (length, terms) = self.documents.entry(key.clone()).or_default();
            *length = hit.document_length;
            *terms += 1;
            term.insert(key, value(hit));
        }
        term
    }

    pub fn finish(
        mut self,
        mode: FullTextMode,
        terms: usize,
    ) -> impl ExactSizeIterator<Item = (DocumentKey, u32)> {
        if mode != FullTextMode::Any {
            self.documents.retain(|_, (_, hits)| *hits == terms);
        }
        self.documents
            .into_iter()
            .map(|(key, (length, _))| (key, length))
    }
}

#[cfg(test)]
mod frequency_only;
