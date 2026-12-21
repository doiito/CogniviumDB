//! Work floor for a fixed Any query. This diagnostic does not replace
//! the full release run or change any of its queries, limits or samples.
use super::*;
use cognivium_analyzer_unicode::{DEFAULT_LIMITS, UnicodeAnalyzer};
use cognivium_index_api::Analyzer;
use cognivium_types::ProviderId;

#[test]
fn case_number_work_floor_includes_analysis_union_and_fusion() {
    const LOCAL: usize = 128;
    const ROWS: usize = 100_000;

    let probes = corpus::probes(false);
    let case = probes.iter().find(|p| p.category == "case").unwrap();
    let analyzer = UnicodeAnalyzer::new(
        ProviderId::parse("builtin.analyzer.unicode").unwrap(),
        DEFAULT_LIMITS,
    )
    .unwrap();
    let folded = case.text.replace('（', "(").replace('）', ")");
    assert_ne!(case.text, folded);
    let original = analyzer.analyze(case.text).unwrap();
    let normalized = analyzer.analyze(&folded).unwrap();
    let analysis = original.len() + normalized.len();
    assert!(original.iter().any(|t| t.term == "号"));
    assert_eq!(analysis, 16);

    // A single unconditionally emitted CJK unigram suffices. Count each
    // document once, regardless of repetitions or matches on other terms.
    let documents = |n| {
        (0..n)
            .filter(|&i| corpus::document(i).contains('号'))
            .count()
    };
    let hits = documents(ROWS);
    assert_eq!(hits, 99_966);
    let dir = tempfile::tempdir().unwrap();
    let mut encoder = Encoder::new(false);
    let db = Arc::new(Database::open(config(&dir, &encoder.model)).unwrap());
    let _labels = load(&db, &mut encoder, LOCAL, &probes, None);
    let generations = publish_with(&encoder.model, encoder.dimensions(), |mut index| {
        if index.index_id == "claim-fulltext" {
            index.provider = "builtin.bm25.paged".into();
        }
        build(&db, index, "case", None)
    });
    let lease = db.frozen_hybrid_claims("tenant-a", generations).unwrap();
    let row = encoder.encode(&[case.text]).pop().unwrap();
    let mut q = request(case, &row, "bm25");
    let out = lease.search_explained(&q, Default::default()).unwrap();
    let trace = out.explanation.as_ref().unwrap();
    let text = trace.channels["fulltext"];
    assert_eq!(text.returned, DEPTH);
    assert_eq!(trace.fusion.index_work, DEPTH);
    assert_eq!(text.cost.index_work, documents(LOCAL) + analysis);
    let need = text.cost.index_work + DEPTH;
    assert_eq!(trace.total.index_work, need);
    let floor = analysis + hits + DEPTH;
    eprintln!(
        "case work lower bound {analysis} + {hits} + {DEPTH} = {floor}, original budget {}",
        q.max_index_work
    );
    assert_eq!(floor, 100_014);
    assert!(floor > q.max_index_work);

    // Exercise the real boundary on the independent fixture.
    q.max_index_work = need;
    let exact = lease.search(&q).unwrap();
    assert_eq!(exact.remaining_index_work, 0);
    assert_eq!(exact.fused, out.fused);
    q.max_index_work -= 1;
    assert!(
        matches!(lease.search(&q), Err(cogniviumdb::Error::CodedConflict { code, .. }) if code == "BUDGET_EXCEEDED")
    );
}
