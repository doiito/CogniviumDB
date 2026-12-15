use super::*;
use cognivium_index_bm25_core::candidate_keys;

fn key(id: usize) -> DocumentKey {
    DocumentKey {
        tenant: "t".to_owned(),
        id: format!("doc-{id:03}"),
    }
}

#[test]
fn candidate_identity_and_term_order_match_core_for_repeated_and_missing_terms() {
    let mut cases = 0;
    for mode in [FullTextMode::Any, FullTextMode::All, FullTextMode::Phrase] {
        for words in [
            &[0_usize, 1, 2][..],
            &[1, 0, 1],
            &[1, 1],
            &[1, 2, 3, 4],
            &[4],
            &[0],
        ] {
            let mut candidates = Candidates::default();
            let mut actual = QueryTerms::new(mode, words.len());
            let mut reference = Vec::new();
            let mut lengths = BTreeMap::new();
            for (index, &word) in words.iter().enumerate() {
                let mut old = BTreeMap::new();
                let mut term = BTreeMap::new();
                for id in 0_usize..128 {
                    if word == 4 || (id + word).is_multiple_of(5) {
                        continue;
                    }
                    let positions: Vec<_> = (0..=id % 7).map(|p| (p * 4 + word) as u32).collect();
                    let length = 100 + index as u32;
                    lengths.insert(key(id), length);
                    term.insert(
                        key(id),
                        TermHit::from_memory(length, &positions, mode == FullTextMode::Phrase),
                    );
                    old.insert(key(id), positions);
                }
                reference.push(old);
                actual.push(term, &mut candidates);
            }
            let expected = candidate_keys(&reference, mode);
            let keys = candidates.finish(mode, words.len());
            assert_eq!(keys.len(), expected.len());
            for ((id, length), old_id) in keys.zip(expected) {
                assert_eq!(id, old_id);
                assert_eq!(length, lengths[&id]);
                let exact = |df: usize, tf: usize| tf as f32 / df as f32;
                let wanted = (mode != FullTextMode::Phrase || matches_phrase(&old_id, &reference))
                    .then(|| {
                        reference
                            .iter()
                            .filter_map(|term| {
                                term.get(&old_id).map(|pos| exact(term.len(), pos.len()))
                            })
                            .fold(0.0_f32, |sum, value| sum + value)
                            .to_bits()
                    });
                assert_eq!(actual.score(&id, exact).map(f32::to_bits), wanted);
            }
            cases += 1;
        }
    }
    assert_eq!(cases, 18);
    eprintln!("A2 candidate_cases={cases}");
}
