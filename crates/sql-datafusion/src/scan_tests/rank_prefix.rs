use super::*;
use arrow_array::UInt64Array;
use std::sync::atomic::AtomicUsize;

const N: usize = 4096;
const SQL: &str = "SELECT hit_rank, id FROM retrieval_hits ORDER BY hit_rank ASC LIMIT 2 OFFSET 1";

#[derive(Debug, Default)]
struct Ranked {
    disable: bool,
    malformed: bool,
    calls: AtomicUsize,
    rows: AtomicUsize,
    bytes: AtomicUsize,
}

impl Ranked {
    fn batches(n: usize) -> [RecordBatch; 2] {
        let hits = RecordBatch::try_from_iter([
            (
                "hit_rank",
                Arc::new(UInt64Array::from_iter_values(1..=n as u64)) as ArrayRef,
            ),
            (
                "id",
                Arc::new(StringArray::from_iter_values(
                    (1..=n).map(|i| format!("claim-{i:04}")),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        let edges = RecordBatch::try_from_iter([(
            "claim_id",
            Arc::new(StringArray::from_iter_values(
                (1..=n).map(|i| format!("claim-{i:04}")),
            )) as ArrayRef,
        )])
        .unwrap();
        [hits, edges]
    }
    fn record(&self, batches: &[RecordBatch]) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.rows.store(batches[0].num_rows(), Ordering::Relaxed);
        self.bytes.store(
            batches.iter().map(RecordBatch::get_array_memory_size).sum(),
            Ordering::Relaxed,
        );
    }
}
impl RankedHits for Ranked {
    fn retrieve_hit_prefix(&self, end: usize) -> Result<RecordBatch> {
        let [mut hits, _] = Self::batches(end.min(N));
        if self.malformed {
            hits = RecordBatch::try_new(
                hits.schema(),
                vec![
                    Arc::new(UInt64Array::from(vec![1, 3, 3])),
                    hits.column(1).clone(),
                ],
            )?;
        }
        self.record(std::slice::from_ref(&hits));
        Ok(hits)
    }
}
impl RetrievalSource for Ranked {
    fn ranked_hits(&self) -> Option<&dyn RankedHits> {
        (!self.disable).then_some(self)
    }
    fn schemas(&self) -> [SchemaRef; 2] {
        Self::batches(0).map(|b| b.schema())
    }
    fn retrieve(&self) -> Result<[RecordBatch; 2]> {
        let result = Self::batches(N);
        self.record(&result);
        Ok(result)
    }
}

#[tokio::test]
async fn authorized_analysis_accounts_for_the_same_lazy_prefix_and_output() {
    let src = Arc::new(Ranked::default());
    let query = format!("EXPLAIN ANALYZE {SQL}");
    assert!(
        query_with_sources(&query, vec![], Limits::default(), None, Some(src.clone()))
            .await
            .is_err()
    );
    assert_eq!(src.calls.load(Ordering::Relaxed), 0);
    let run = |limits| {
        query_with_analysis(
            &query,
            vec![],
            limits,
            None,
            Some(src.clone()),
            Analysis::Enabled,
        )
    };
    let result = run(Limits::default()).await.unwrap();
    assert_eq!(src.calls.load(Ordering::Relaxed), 1);
    assert_eq!(src.rows.load(Ordering::Relaxed), 3);
    let batch = &result.batches[0];
    let op = batch
        .column_by_name("operator")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let hit = op
        .iter()
        .position(|name| name == Some("RetrievalHitsExec"))
        .unwrap();
    let values = |name| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
    };
    assert_eq!(values("output_rows").value(hit), 3);
    assert_eq!(values("result_rows").value(0), 2);
    assert!(!format!("{batch:?}").contains("claim-"));
    for limits in [
        Limits {
            execution_bytes: 1024,
            ..Default::default()
        },
        Limits {
            output_rows: 1,
            ..Default::default()
        },
        Limits {
            output_bytes: 16,
            ..Default::default()
        },
        Limits {
            input_bytes: 1,
            ..Default::default()
        },
    ] {
        assert!(run(limits).await.is_err());
    }
    assert!(
        query_with_analysis(
            "EXPLAIN ANALYZE SELECT 1",
            vec![],
            Limits {
                output_bytes: 16,
                ..Default::default()
            },
            None,
            None,
            Analysis::Enabled
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn native_sorted_page_delivers_only_the_requested_prefix() {
    let src = Arc::new(Ranked::default());
    let output = query_with_sources(SQL, vec![], Limits::default(), None, Some(src.clone()))
        .await
        .unwrap();
    let ranks = output
        .batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(ranks, [2, 3]);
    let rows = src.rows.load(Ordering::Relaxed);
    eprintln!(
        "RANKED_INPUT rows={rows} bytes={}",
        src.bytes.load(Ordering::Relaxed)
    );
    assert_eq!(src.calls.load(Ordering::Relaxed), 1);
    assert_eq!(rows, 3);
}

#[tokio::test]
async fn rank_prefix_same_results_and_full_fallback_for_semantic_barriers() {
    for (stmt, expected) in [
        (
            "SELECT h.hit_rank,h.id FROM retrieval_hits h ORDER BY hit_rank LIMIT 1",
            1,
        ),
        (
            "SELECT hit_rank,id FROM retrieval_hits ORDER BY hit_rank DESC LIMIT 1",
            N,
        ),
        (
            "SELECT hit_rank,id FROM retrieval_hits WHERE hit_rank>1 ORDER BY hit_rank LIMIT 1",
            N,
        ),
        (
            "SELECT hit_rank,id FROM retrieval_hits ORDER BY hit_rank, id LIMIT 1",
            N,
        ),
        (
            "SELECT id AS hit_rank FROM retrieval_hits ORDER BY hit_rank LIMIT 1",
            N,
        ),
        (
            "SELECT hit_rank+1 AS hit_rank FROM retrieval_hits ORDER BY hit_rank LIMIT 1",
            N,
        ),
        (
            "SELECT hit_rank,id FROM retrieval_hits ORDER BY hit_rank LIMIT 1 OFFSET 5000",
            N,
        ),
        (
            "SELECT h.hit_rank,h.id FROM retrieval_hits h JOIN claim_evidence e ON h.id=e.claim_id ORDER BY h.hit_rank LIMIT 1",
            N,
        ),
        (
            "SELECT hit_rank,id FROM (SELECT hit_rank,id FROM retrieval_hits ORDER BY hit_rank LIMIT 2) t ORDER BY hit_rank DESC LIMIT 1",
            N,
        ),
    ] {
        let mut oracle = None;
        for disable in [true, false] {
            let src = Arc::new(Ranked {
                disable,
                ..Default::default()
            });
            let result =
                query_with_sources(stmt, vec![], Limits::default(), None, Some(src.clone()))
                    .await
                    .unwrap();
            assert_eq!(src.calls.load(Ordering::Relaxed), 1, "{stmt}");
            assert_eq!(
                src.rows.load(Ordering::Relaxed),
                if disable { N } else { expected },
                "{stmt}"
            );
            if let Some(full) = &oracle {
                assert_eq!(&result.batches, full, "{stmt}")
            } else {
                oracle = Some(result.batches);
            }
        }
    }
}

#[tokio::test]
async fn malformed_or_unfunded_ranked_delivery_has_no_partial_result_or_retry() {
    for (malformed, bytes) in [(true, 1 << 18), (false, 1)] {
        let src = Arc::new(Ranked {
            malformed,
            ..Default::default()
        });
        let result = query_with_sources(
            SQL,
            vec![],
            Limits {
                input_bytes: bytes,
                ..Default::default()
            },
            None,
            Some(src.clone()),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(src.calls.load(Ordering::Relaxed), 1);
        assert_eq!(src.rows.load(Ordering::Relaxed), 3);
    }
}
