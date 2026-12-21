use super::*;
use arrow_array::{Array, StringArray, UInt64Array};

#[tokio::test]
async fn analysis_runs_the_bounded_native_query_once_without_echoing_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    write(&db, "tenant-a", 0, 1);
    let used = db.metrics().unwrap().query_result_memory.used;
    let statement = "EXPLAIN ANALYZE SELECT valid_time_ms AS private_alias, 'private_value' AS note FROM cdb_visible_counts('resources', 0, 5, 1)";
    let mut q = request(statement);
    q.max_scan_rows = 1;
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(out.scanned_rows, 1);
    assert_eq!(out.batches().len(), 1);
    let batch = &out.batches()[0];
    let col = |s| {
        batch
            .column_by_name(s)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
    };
    let names = batch
        .column_by_name("operator")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let native: Vec<_> = names
        .iter()
        .enumerate()
        .filter_map(|(i, n)| (n == Some("VisibleCountsExec")).then_some(i))
        .collect();
    assert_eq!(native.len(), 1);
    assert_eq!(col("result_rows").value(0), 5);
    assert_eq!(col("output_rows").value(native[0]), 5);
    assert!(!col("native_elapsed_ns").is_null(native[0]));
    assert!(!col("elapsed_ns").is_null(0));
    assert!(col("parent_id").is_null(0));
    for i in 0..batch.num_rows() {
        assert_eq!(col("node_id").value(i), i as u64);
        if i > 0 {
            assert!(!col("parent_id").is_null(i));
            assert!(col("parent_id").value(i) < i as u64);
        }
    }
    let dump = format!("{batch:?}");
    for secret in ["private_alias", "private_value", "tenant-a", "resources"] {
        assert!(!dump.contains(secret));
    }
    drop(out);
    q.max_rows = 4;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_rows = 100;
    for invalid in [
        "EXPLAIN SELECT 1",
        "EXPLAIN ANALYZE VERBOSE SELECT 1",
        "EXPLAIN ANALYZE EXPLAIN ANALYZE SELECT 1",
        "EXPLAIN ANALYZE DROP TABLE resources",
        "EXPLAIN ANALYZE SELECT 1; SELECT 2",
        "EXPLAIN ANALYZE SELECT * FROM read_csv('file')",
    ] {
        q.sql = invalid.to_owned();
        assert!(db.query_sql("tenant-a", &q).await.is_err(), "{invalid}");
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, used);
}
