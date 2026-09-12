use std::collections::{BTreeMap, BTreeSet};

use cognivium_index_api::FullTextMode;
use cognivium_types::ResourceId;

use crate::DocumentKey;

pub fn normalize_query_terms(terms: &[String], mode: FullTextMode) -> Vec<String> {
    if mode == FullTextMode::Phrase {
        return terms.to_vec();
    }
    terms
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub fn candidate_keys(
    postings_by_term: &[BTreeMap<DocumentKey, Vec<u32>>],
    mode: FullTextMode,
) -> BTreeSet<DocumentKey> {
    let Some(first) = postings_by_term.first() else {
        return BTreeSet::new();
    };
    let mut keys = first.keys().cloned().collect::<BTreeSet<_>>();
    for postings in &postings_by_term[1..] {
        if mode == FullTextMode::Any {
            keys.extend(postings.keys().cloned());
        } else {
            keys.retain(|key| postings.contains_key(key));
        }
    }
    keys
}

pub fn matches_phrase(
    key: &DocumentKey,
    postings_by_term: &[BTreeMap<DocumentKey, Vec<u32>>],
) -> bool {
    let Some(first) = postings_by_term
        .first()
        .and_then(|postings| postings.get(key))
    else {
        return false;
    };
    first.iter().any(|start| {
        postings_by_term
            .iter()
            .enumerate()
            .skip(1)
            .all(|(offset, postings)| {
                u32::try_from(offset)
                    .ok()
                    .and_then(|offset| start.checked_add(offset))
                    .is_some_and(|position| {
                        postings
                            .get(key)
                            .is_some_and(|positions| positions.binary_search(&position).is_ok())
                    })
            })
    })
}

pub fn bm25_term_score(
    document_count: f32,
    document_frequency: f32,
    term_frequency: f32,
    document_length: f32,
    average_length: f32,
    k1: f32,
    b: f32,
) -> f32 {
    let idf = (1.0 + (document_count - document_frequency + 0.5) / (document_frequency + 0.5)).ln();
    let denominator = term_frequency + k1 * (1.0 - b + b * document_length / average_length);
    idf * (term_frequency * (k1 + 1.0)) / denominator
}

pub fn sort_ranked(ranked: &mut [(ResourceId, f32)]) {
    ranked.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(id: &str) -> DocumentKey {
        DocumentKey {
            tenant: "tenant-a".into(),
            id: id.into(),
        }
    }

    #[test]
    fn candidate_and_phrase_semantics_are_stable() {
        let first = BTreeMap::from([(key("a"), vec![1, 4]), (key("b"), vec![0])]);
        let second = BTreeMap::from([(key("a"), vec![2, 8]), (key("c"), vec![1])]);
        let postings = vec![first, second];
        assert_eq!(candidate_keys(&postings, FullTextMode::Any).len(), 3);
        assert_eq!(
            candidate_keys(&postings, FullTextMode::All),
            BTreeSet::from([key("a")])
        );
        assert!(matches_phrase(&key("a"), &postings));
        assert!(!matches_phrase(&key("b"), &postings));
    }

    #[test]
    fn scoring_and_tie_break_are_deterministic() {
        assert_eq!(
            bm25_term_score(10.0, 2.0, 3.0, 8.0, 7.0, 1.2, 0.75).to_bits(),
            0x4010_94c6
        );
        let mut ranked = vec![
            (ResourceId::parse("b").unwrap(), 1.0),
            (ResourceId::parse("a").unwrap(), 1.0),
        ];
        sort_ranked(&mut ranked);
        assert_eq!(ranked[0].0.as_str(), "a");
    }
}
