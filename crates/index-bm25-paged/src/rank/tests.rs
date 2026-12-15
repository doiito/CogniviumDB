use super::*;
use cognivium_index_bm25_core::sort_ranked;

fn compare(count: usize, limit: usize) -> (usize, usize) {
    let mut full = Vec::with_capacity(count.min(limit));
    let mut bounded = RankedHits::new(count, limit);
    for i in 0..count {
        let id = format!("文档-{:05}", count - i);
        let score = match i % 9 {
            0 => -0.0,
            1 => 0.0,
            2 => f32::MIN_POSITIVE,
            _ => ((i * 17) % 13) as f32,
        };
        full.push((ResourceId::parse(id.clone()).unwrap(), score));
        bounded.push(id, score).unwrap();
        assert!(bounded.hits.capacity() <= count.min(limit.saturating_mul(2)));
    }
    sort_ranked(&mut full);
    full.truncate(limit);
    let actual = bounded.finish();
    assert_eq!(actual.len(), full.len());
    for ((a, x), (b, y)) in actual.iter().zip(&full) {
        assert_eq!(a, b);
        assert_eq!(x.to_bits(), y.to_bits());
    }
    (full.capacity(), actual.capacity())
}

#[test]
fn every_window_edge_and_tie_matches_core_full_sort() {
    for n in 0..=96 {
        for k in 1..=n + 2 {
            compare(n, k);
        }
        compare(n, usize::MAX);
    }
}

#[test]
fn many_hits_keep_a_small_result_buffer() {
    let (old, new) = compare(65_536, 10);
    assert!(old >= 65_536);
    assert_eq!(new, 20);
    eprintln!(
        "A3 slots_before={old} slots_after={new} slot_bytes={}",
        size_of::<Hit>()
    );
}

#[test]
fn sparse_phrase_matches_allocate_the_second_batch_only_when_needed() {
    let mut hits = RankedHits::new(65_536, 10);
    for i in 0..10 {
        hits.push(format!("doc-{i}"), 1.0).unwrap();
    }
    assert_eq!(hits.hits.capacity(), 10);
    hits.push("last".into(), f32::MAX).unwrap();
    assert_eq!(hits.hits.capacity(), 20);
    let result = hits.finish();
    assert_eq!(result.len(), 10);
    assert_eq!(result[0].0.as_str(), "last");
    assert_eq!(result[9].0.as_str(), "doc-8");
}

#[test]
fn late_invalid_hits_fail_before_or_after_partitioning() {
    for prefix in [2, 3, 4, 31] {
        for (id, score, message) in [
            (" ", 0.0, "candidate resource ID is invalid"),
            (" ", f32::NAN, "BM25 score is non-finite"),
            ("z", f32::NEG_INFINITY, "BM25 score is non-finite"),
        ] {
            let mut hits = RankedHits::new(prefix + 1, 1);
            for i in 0..prefix {
                hits.push(format!("doc-{i}"), 10.0).unwrap();
            }
            let error = hits.push(id.into(), score).unwrap_err();
            assert_eq!(error.code, "PAGED_FULLTEXT_CORRUPT");
            assert_eq!(error.message, message);
        }
    }
}
