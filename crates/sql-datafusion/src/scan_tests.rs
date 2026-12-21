use super::*;
mod finite;
mod rank_prefix;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Debug, Default)]
struct Probe {
    opens: Mutex<Vec<(Vec<usize>, Option<String>)>>,
    closed: Arc<AtomicBool>,
    rows: usize,
    fail: bool,
    pause: bool,
}

struct Guard(Arc<AtomicBool>);
impl Drop for Guard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn batch(start: usize, end: usize) -> RecordBatch {
    let id = StringArray::from_iter_values((start..end).map(|i| format!("key-{i}")));
    let value = Int64Array::from_iter_values((start..end).map(|i| i as i64));
    RecordBatch::try_from_iter([
        ("id", Arc::new(id) as ArrayRef),
        ("value", Arc::new(value) as ArrayRef),
    ])
    .unwrap()
}

impl Probe {
    fn table(self: &Arc<Self>) -> Table {
        Table::snapshot("facts", batch(0, 0).schema(), self.clone())
    }
}

impl Snapshot for Probe {
    fn open(&self, columns: &[usize], id: Option<&str>) -> Result<Pages> {
        self.opens
            .lock()
            .unwrap()
            .push((columns.to_vec(), id.map(String::from)));
        let guard = Guard(self.closed.clone());
        let columns = columns.to_vec();
        let (rows, fail, pause) = (self.rows, self.fail, self.pause);
        Ok(Box::new((0..rows).step_by(97).map(move |i| {
            let _alive = &guard;
            if pause {
                std::thread::sleep(Duration::from_millis(80));
            }
            if i > 0 && fail {
                return Err(exhausted("scan budget"));
            }
            // Deliberately return a superset, even when given an exact id hint.
            Ok(batch(i, (i + 97).min(rows)).project(&columns)?)
        })))
    }
}

async fn number(probe: &Arc<Probe>, sql: &str) -> i64 {
    let result = query(sql, vec![probe.table()], Limits::default())
        .await
        .unwrap();
    result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn projection_count_and_residual_predicates() {
    for rows in [0, 100, 101, 10_000, 10_001] {
        let source = Arc::new(Probe {
            rows,
            ..Default::default()
        });
        assert_eq!(
            number(&source, "SELECT count(*) FROM facts").await,
            rows as i64
        );
        assert_eq!(
            number(&source, "SELECT count(*) FROM facts WHERE value >= 98").await,
            rows.saturating_sub(98) as i64
        );
        let calls = source.opens.lock().unwrap();
        assert_eq!(calls.as_slice(), [(vec![], None), (vec![1], None)]);
    }
}

#[tokio::test]
async fn only_plain_id_equality_is_hinted_and_rechecked() {
    let source = Arc::new(Probe {
        rows: 500,
        ..Default::default()
    });
    assert_eq!(
        number(
            &source,
            "SELECT value FROM facts WHERE id='key-411' LIMIT 1"
        )
        .await,
        411
    );
    assert_eq!(
        number(
            &source,
            "SELECT count(*) FROM facts WHERE id='key-1' OR value=9"
        )
        .await,
        2
    );
    let calls = source.opens.lock().unwrap();
    assert_eq!(calls[0].1.as_deref(), Some("key-411"));
    assert_eq!(calls[1].1, None);
}

#[tokio::test]
async fn failure_after_a_full_page_drops_the_reader() {
    let source = Arc::new(Probe {
        rows: 200,
        fail: true,
        ..Default::default()
    });
    assert!(
        query(
            "SELECT * FROM facts",
            vec![source.table()],
            Limits::default()
        )
        .await
        .is_err()
    );
    assert!(source.closed.load(Ordering::Acquire));
    let source = Arc::new(Probe {
        rows: 200,
        ..Default::default()
    });
    assert!(
        query(
            "SELECT * FROM facts",
            vec![source.table()],
            Limits {
                input_bytes: 1,
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert!(source.closed.load(Ordering::Acquire));
}

#[tokio::test]
async fn cancellation_releases_an_active_reader() {
    let source = Arc::new(Probe {
        rows: 500,
        pause: true,
        ..Default::default()
    });
    let table = source.table();
    let task =
        tokio::spawn(
            async move { query("SELECT * FROM facts", vec![table], Limits::default()).await },
        );
    tokio::time::timeout(Duration::from_secs(5), async {
        while source.opens.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        while !source.closed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[derive(Debug, Default)]
struct FilterProbe {
    filters: Mutex<Vec<Predicate>>,
    fetch: Mutex<Option<usize>>,
}

impl Snapshot for FilterProbe {
    fn open(&self, _: &[usize], _: Option<&str>) -> Result<Pages> {
        panic!("expected the scan interface")
    }

    fn open_scan(
        &self,
        columns: &[usize],
        filters: &[Predicate],
        fetch: Option<usize>,
    ) -> Result<Pages> {
        self.filters.lock().unwrap().extend_from_slice(filters);
        *self.fetch.lock().unwrap() = fetch;
        // No filtering in the mock. Incorrectly declaring Exact or pushing
        // LIMIT ahead of a residual predicate will change the answer.
        let batch = batch(0, 20).project(columns)?;
        Ok(Box::new(std::iter::once(Ok(batch))))
    }
}

async fn scan_hints(condition: &str, expected: i64) -> Vec<Predicate> {
    let probe = Arc::new(FilterProbe::default());
    let table = Table::snapshot("facts", batch(0, 0).schema(), probe.clone());
    let sql = format!("SELECT count(*) FROM facts WHERE {condition}");
    let out = query(&sql, vec![table], Limits::default()).await.unwrap();
    assert_eq!(integer_at(&out), expected);
    assert_eq!(*probe.fetch.lock().unwrap(), None);
    probe.filters.lock().unwrap().clone()
}

fn integer_at(out: &Output) -> i64 {
    out.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn maps_membership_reversed_ranges_and_preserves_residuals() {
    let hints = scan_hints("id IN ('key-2', 'key-6', 'key-2', 'key-8')", 3).await;
    assert_eq!(
        hints,
        vec![Predicate {
            field: "id".into(),
            condition: Condition::In(
                ["key-2", "key-6", "key-8"]
                    .map(|s| Literal::Text(s.into()))
                    .to_vec()
            ),
        }]
    );
    for condition in ["3 <= value AND value <= 7", "value BETWEEN 3 AND 7"] {
        let hints = scan_hints(condition, 5).await;
        for (op, n) in [(Comparison::GreaterEqual, 3), (Comparison::LessEqual, 7)] {
            assert!(
                hints.contains(&Predicate {
                    field: "value".into(),
                    condition: Condition::Compare(op, Literal::Signed(n)),
                }),
                "{condition}: {hints:?}"
            );
        }
    }
    assert!(scan_hints("id='key-1' OR value=7", 2).await.is_empty());
    assert!(
        scan_hints("id NOT IN ('key-0','key-1')", 18)
            .await
            .is_empty()
    );
    assert!(scan_hints("id LIKE 'key-_2%'", 1).await.is_empty());
    assert!(
        scan_hints("CAST(value AS VARCHAR) LIKE '1%'", 11)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn only_safe_fetch_reaches_snapshot() {
    for (sql, count, fetch) in [
        ("SELECT value FROM facts LIMIT 1", 0, Some(1)),
        (
            "SELECT value FROM facts WHERE value >= 12 LIMIT 1",
            12,
            None,
        ),
        (
            "SELECT value FROM facts ORDER BY value DESC LIMIT 1",
            19,
            None,
        ),
    ] {
        let source = Arc::new(FilterProbe::default());
        let table = Table::snapshot("facts", batch(0, 0).schema(), source.clone());
        let out = query(sql, vec![table], Limits::default()).await.unwrap();
        assert_eq!(integer_at(&out), count);
        assert_eq!(*source.fetch.lock().unwrap(), fetch, "{sql}");
    }
}

async fn joined_inputs(sql: &str, keys: Vec<Option<String>>, count: i64) -> Vec<Predicate> {
    let probe = Arc::new(FilterProbe::default());
    let target = Table::snapshot("facts", batch(0, 0).schema(), probe.clone()).with_join_key("id");
    let keys = StringArray::from(keys);
    let batch = RecordBatch::try_from_iter([("fact_id", Arc::new(keys) as ArrayRef)]).unwrap();
    let input = Table::new("hits", batch.schema(), vec![batch]).with_join_key("fact_id");
    let out = query(sql, vec![target, input], Limits::default())
        .await
        .unwrap();
    assert_eq!(integer_at(&out), count);
    probe.filters.lock().unwrap().clone()
}

#[tokio::test]
async fn finite_inner_join_narrows_keys_without_changing_multiplicity() {
    let keys = || {
        vec![
            Some("key-7".into()),
            None,
            Some("key-7".into()),
            Some("key-1".into()),
        ]
    };
    for sql in [
        "SELECT count(*) FROM hits h JOIN facts f ON h.fact_id=f.id",
        "SELECT count(*) FROM facts f JOIN hits h ON h.fact_id=f.id",
    ] {
        let hints = joined_inputs(sql, keys(), 3).await;
        assert!(
            hints.contains(&Predicate {
                field: "id".into(),
                condition: Condition::In(vec![
                    Literal::Text("key-1".into()),
                    Literal::Text("key-7".into())
                ]),
            }),
            "{hints:?}"
        );
        assert!(joined_inputs(sql, vec![], 0).await.is_empty());
        let large = (0..257).map(|i| Some(format!("key-{i}"))).collect();
        assert!(joined_inputs(sql, large, 20).await.is_empty());
    }
    let outer = "SELECT count(*) FROM facts f LEFT JOIN hits h ON h.fact_id=f.id";
    assert!(joined_inputs(outer, keys(), 21).await.is_empty());
    let subquery =
        "SELECT count(*) FROM (SELECT * FROM facts LIMIT 3) f JOIN hits h ON h.fact_id=f.id";
    assert!(joined_inputs(subquery, keys(), 1).await.is_empty());
}

#[derive(Default)]
struct Recall {
    calls: std::sync::atomic::AtomicUsize,
    fail: bool,
}

impl Recall {
    fn batches() -> [RecordBatch; 2] {
        let relation = |field, keys| {
            RecordBatch::try_from_iter([(field, Arc::new(StringArray::from(keys)) as ArrayRef)])
                .unwrap()
        };
        [
            relation("id", vec!["key-2", "key-7"]),
            relation("claim_id", vec!["key-7", "key-7"]),
        ]
    }
}

impl RetrievalSource for Recall {
    fn schemas(&self) -> [SchemaRef; 2] {
        Self::batches().map(|b| b.schema())
    }

    fn retrieve(&self) -> Result<[RecordBatch; 2]> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.fail {
            return Err(exhausted("native recall budget"));
        }
        Ok(Self::batches())
    }
}

#[tokio::test]
async fn retrieval_planning_binds_private_leaves_without_business_reads() {
    let recall = Arc::new(Recall::default());
    let budget = Arc::new(scan::InputBudget::new(4096));
    let planner = native::Planner {
        source: None,
        retrieval: Some(native::Retrieval::new(recall.clone(), budget.clone())),
        budget,
    };
    let ctx = session(Limits::default(), Some(planner)).unwrap();
    let state = ctx.state();
    for (table, node) in [
        ("retrieval_hits", "RetrievalHits"),
        ("claim_evidence", "ClaimEvidence"),
    ] {
        let plan = state
            .create_logical_plan(&format!("SELECT * FROM {table}"))
            .await
            .unwrap();
        let plan = native::bind(plan).unwrap();
        assert!(plan.display_indent().to_string().contains(node));
        let physical = state.create_physical_plan(&plan).await.unwrap();
        // The physical optimizer can place a CooperativeExec above the leaf.
        let tree = datafusion::physical_plan::displayable(physical.as_ref())
            .indent(false)
            .to_string();
        assert!(
            tree.lines()
                .any(|line| line.trim() == format!("{node}Exec")),
            "{tree}"
        );
    }
    for sql in [
        "SELECT missing FROM retrieval_hits",
        "SELECT * FROM retrieval_hits JOIN claim_evidence ON TRUE",
        "SELECT * FROM retrieval_hits; SELECT 2",
        "DELETE FROM retrieval_hits",
    ] {
        assert!(
            query_with_sources(sql, vec![], Limits::default(), None, Some(recall.clone()))
                .await
                .is_err(),
            "{sql}"
        );
    }
    for sql in [
        "SELECT 1",
        "WITH retrieval_hits AS (SELECT 1 AS id) SELECT * FROM retrieval_hits",
        "SELECT * FROM retrieval_hits LIMIT 0",
    ] {
        query_with_sources(sql, vec![], Limits::default(), None, Some(recall.clone()))
            .await
            .unwrap();
    }
    assert_eq!(recall.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn retrieval_shared_outcome_is_charged_once_and_fails_as_a_unit() {
    let bytes: usize = Recall::batches()
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum();
    for (input_bytes, fail, succeeds) in [
        (bytes, false, true),
        (bytes - 1, false, false),
        (bytes, true, false),
    ] {
        let recall = Arc::new(Recall {
            fail,
            ..Default::default()
        });
        let outcome = query_with_sources(
            "SELECT count(*) FROM retrieval_hits h LEFT JOIN claim_evidence e ON e.claim_id=h.id JOIN retrieval_hits r ON r.id=h.id",
            vec![], Limits {input_bytes, ..Default::default()}, None, Some(recall.clone()),
        ).await;
        if succeeds {
            assert_eq!(integer_at(&outcome.unwrap()), 3);
        } else {
            let reason = outcome.unwrap_err().to_string();
            assert!(
                reason.contains(if fail {
                    "native recall budget"
                } else {
                    "SQL input bytes"
                }),
                "{reason}"
            );
        }
        assert_eq!(recall.calls.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn retrieval_stage_limits_only_the_joined_snapshot_and_preserves_rows() {
    for (sql, count, filtered) in [
        (
            "SELECT count(*) FROM retrieval_hits h JOIN claim_evidence e ON e.claim_id=h.id JOIN facts f ON f.id=e.claim_id",
            2,
            true,
        ),
        (
            "SELECT count(*) FROM retrieval_hits h JOIN claim_evidence e ON e.claim_id=h.id JOIN facts f ON f.id=h.id AND f.value >= 0",
            2,
            true,
        ),
        (
            "SELECT count(*) FROM retrieval_hits h LEFT JOIN claim_evidence e ON e.claim_id=h.id JOIN facts f ON f.id=h.id",
            3,
            false,
        ),
        (
            "SELECT count(*) FROM retrieval_hits h JOIN claim_evidence e ON e.claim_id=h.id LEFT JOIN facts f ON f.id=e.claim_id",
            2,
            false,
        ),
        (
            "SELECT count(*) FROM retrieval_hits h JOIN facts f ON h.id=f.id",
            2,
            true,
        ),
        (
            "SELECT count(*) FROM facts f JOIN claim_evidence e ON e.claim_id=f.id",
            2,
            true,
        ),
        (
            "SELECT count(*) FROM facts f LEFT JOIN claim_evidence e ON e.claim_id=f.id",
            21,
            false,
        ),
        (
            "SELECT count(*) FROM facts f JOIN (SELECT * FROM retrieval_hits LIMIT 1) h ON h.id=f.id",
            1,
            false,
        ),
        (
            "SELECT count(*) FROM facts f JOIN retrieval_hits h ON h.id=f.id JOIN claim_evidence e ON e.claim_id=h.id",
            2,
            true,
        ),
    ] {
        let probe = Arc::new(FilterProbe::default());
        let target =
            Table::snapshot("facts", batch(0, 0).schema(), probe.clone()).with_join_key("id");
        let recall = Arc::new(Recall::default());
        let output = query_with_sources(
            sql,
            vec![target],
            Limits::default(),
            None,
            Some(recall.clone()),
        )
        .await
        .unwrap();
        assert_eq!(integer_at(&output), count, "{sql}");
        assert_eq!(!probe.filters.lock().unwrap().is_empty(), filtered, "{sql}");
        assert_eq!(recall.calls.load(Ordering::Relaxed), 1, "{sql}");
    }
}
