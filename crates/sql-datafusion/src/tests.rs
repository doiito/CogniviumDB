use super::*;
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};

fn rows() -> Table {
    let batch = RecordBatch::try_from_iter([
        (
            "status",
            Arc::new(StringArray::from(vec!["ok", "ok", "skip", "ok"])) as ArrayRef,
        ),
        (
            "predicate",
            Arc::new(StringArray::from(vec!["a", "b", "a", "a"])) as ArrayRef,
        ),
        (
            "price",
            Arc::new(Int64Array::from(vec![Some(2), Some(7), Some(1), None])) as ArrayRef,
        ),
    ])
    .unwrap();
    Table::new("hits", batch.schema(), vec![batch.clone(), batch])
}

fn integer(batch: &RecordBatch, column: usize, row: usize) -> i64 {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(row)
}

#[tokio::test]
async fn reporting_functions_preserve_nulls_and_the_closed_function_set() {
    let out = query(
        "SELECT count(*), count(price), min(price), max(price), sum(price), avg(price),
         sum(coalesce(price, 9)), count(nullif(price, 2)) FROM hits",
        vec![rows()],
        Limits::default(),
    )
    .await
    .unwrap();
    let batch = &out.batches[0];
    assert_eq!(batch.num_rows(), 1);
    for (col, expected) in [(0, 8), (1, 6), (2, 1), (3, 7), (4, 20), (6, 38), (7, 4)] {
        assert_eq!(integer(batch, col, 0), expected);
    }
    let avg = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(avg.value(0), 10.0 / 3.0);
    for expr in ["sin(price)", "median(price)", "now()"] {
        let sql = format!("SELECT {expr} FROM hits");
        assert!(
            query(&sql, vec![rows()], Limits::default()).await.is_err(),
            "{expr}"
        );
    }
}

#[tokio::test]
async fn groups_nulls_and_filters_across_batches() {
    let sql = "SELECT predicate, count(*) AS n, count(price) AS m, avg(price) AS p FROM hits
        WHERE status = 'ok' AND (price BETWEEN 1 AND 8 OR price IS NULL) AND predicate IN ('a', 'b')
        GROUP BY predicate ORDER BY predicate";
    let out = query(sql, vec![rows()], Limits::default()).await.unwrap();
    let batch = &out.batches[0];
    assert_eq!(batch.num_rows(), 2);
    assert_eq!((integer(batch, 1, 0), integer(batch, 2, 0)), (4, 2));
    assert_eq!(integer(batch, 1, 1), 2);
    let avg = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((avg.value(0), avg.value(1)), (2., 7.));
}

#[tokio::test]
async fn aggregate_inputs_are_independent_of_output_cap() {
    for n in [0, 100, 101, 10_000, 10_001] {
        let array = Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", array)]).unwrap();
        let table = Table::new(
            "facts",
            batch.schema(),
            if n == 0 { vec![] } else { vec![batch] },
        );
        let out = query(
            "SELECT count(*) FROM facts WHERE id >= 0",
            vec![table],
            Limits {
                output_rows: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(integer(&out.batches[0], 0, 0), n);
    }
}

#[tokio::test]
async fn joins_only_the_supplied_bindings() {
    let mut reference = rows();
    reference.name = "reference".into();
    let out = query(
        "SELECT count(*) FROM hits h JOIN reference r ON r.price = h.price",
        vec![rows(), reference],
        Limits::default(),
    )
    .await
    .unwrap();
    assert_eq!(integer(&out.batches[0], 0, 0), 12);
    assert!(
        query("SELECT * FROM hits", vec![], Limits::default())
            .await
            .is_err()
    );
    assert!(
        query(
            "SELECT * FROM hits",
            vec![rows(), rows()],
            Limits::default()
        )
        .await
        .is_err()
    );
    let mut bad = rows();
    bad.schema = Arc::new(bad.schema.project(&[0]).unwrap());
    assert!(
        query("SELECT * FROM hits", vec![bad], Limits::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn rejects_writes_files_external_functions_and_extra_statements() {
    for sql in [
        "/* query */ DROP TABLE hits",
        "DELETE FROM hits",
        "CREATE VIEW v AS SELECT 1",
        "SET datafusion.execution.target_partitions = 4",
        "SELECT * INTO t FROM hits",
        "COPY hits TO 'forbidden.csv'",
        "SELECT * FROM read_csv('forbidden.csv')",
        "SELECT * FROM 'file:///forbidden.csv'",
        "SELECT * FROM generate_series(1,2)",
        "SELECT * FROM information_schema.tables",
        "SELECT 1; SELECT 2",
        "SELECT * FROM hits a CROSS JOIN hits b",
        "SELECT repeat('x',3)",
        "SHOW TABLES",
    ] {
        assert!(
            query(sql, vec![rows()], Limits::default()).await.is_err(),
            "{sql}"
        );
    }
    let ctx = session(Limits::default(), None).unwrap();
    assert!(ctx.state().table_functions().is_empty());
    assert!(!ctx.runtime_env().disk_manager.tmp_files_enabled());
}

#[tokio::test]
async fn budgets_abort_without_partial_output() {
    for limits in [
        Limits {
            input_bytes: 1,
            ..Default::default()
        },
        Limits {
            output_rows: 5,
            ..Default::default()
        },
        Limits {
            output_bytes: 1,
            ..Default::default()
        },
        Limits {
            execution_bytes: 0,
            ..Default::default()
        },
        Limits {
            timeout: Duration::from_nanos(1),
            ..Default::default()
        },
    ] {
        let result = query("SELECT * FROM hits", vec![rows()], limits).await;
        assert!(
            matches!(result, Err(DataFusionError::ResourcesExhausted(_))),
            "{result:?}"
        );
    }
    let empty = query(
        "SELECT price from hits WHERE false",
        vec![rows()],
        Limits::default(),
    )
    .await
    .unwrap();
    assert!(empty.batches.is_empty());
    assert_eq!(empty.schema.field(0).name(), "price");
}

#[tokio::test]
async fn joins_require_a_key_from_each_input() {
    for condition in [
        "ON TRUE",
        "ON a.price = a.price",
        "ON a.price < b.price",
        "ON a.price = b.price OR a.status = 'ok'",
        "ON a.price = 7 AND b.price = 7",
    ] {
        let sql = format!("SELECT count(*) FROM hits a JOIN hits b {condition}");
        assert!(
            matches!(
                query(&sql, vec![rows()], Limits::default()).await,
                Err(DataFusionError::Plan(_))
            ),
            "accepted {condition}"
        );
    }
    for condition in [
        "USING (price)",
        "ON a.price = b.price",
        "ON a.price > 0 AND b.price = a.price",
    ] {
        let sql = format!("SELECT count(*) FROM hits a JOIN hits b {condition}");
        let out = query(&sql, vec![rows()], Limits::default()).await.unwrap();
        assert_eq!(integer(&out.batches[0], 0, 0), 12);
    }
}
