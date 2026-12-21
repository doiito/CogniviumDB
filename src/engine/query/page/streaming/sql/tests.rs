use super::*;
use crate::engine::query_tests::{query_request, relationship_observation, resource_request};
use arrow_array::Int64Array;

fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.into(),
        valid_time: Some(1),
        deadline_ms: 30_000,
        ..Default::default()
    }
}
fn number(output: &SqlResponse) -> i64 {
    output.batches()[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}
fn database(path: &std::path::Path) -> Arc<Database> {
    let mut config = DatabaseConfig::new(path);
    config.query_pages.maximum_page_rows = 2;
    Arc::new(Database::open(config).unwrap())
}
fn write(db: &Database, tenant: &str, n: usize, price: i64) {
    let attributes = BTreeMap::from([
        ("price".into(), price.into()),
        ("valid_from".into(), 0.into()),
    ]);
    db.upsert_resource(
        tenant,
        &format!("insert-{n}"),
        &resource_request(n, attributes),
    )
    .unwrap();
}

#[tokio::test]
async fn native_pages_historical_projection_and_point_budget() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let mut q = request("SELECT count(*) FROM resources");
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 0);
    for i in 0..5 {
        write(&db, "tenant-a", i, i as i64);
    }
    let snapshot = db.metrics().unwrap().commit_seq;
    assert!(matches!(
        db.upsert_resource(
            "tenant-b",
            "duplicate",
            &resource_request(3, BTreeMap::new())
        ),
        Err(Error::NotFound)
    ));
    write(&db, "tenant-b", 9, 400);
    write(&db, "tenant-a", 5, 5);
    let before = db.metrics().unwrap().query_result_memory.used;
    q.max_rows = 1;
    q.snapshot_seq = Some(snapshot);
    let output = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(output.snapshot_seq, snapshot);
    assert_eq!(number(&output), 5);
    let metrics = db.metrics().unwrap().query_operations.sql;
    assert_eq!(
        (
            metrics.started_total,
            metrics.succeeded_total,
            metrics.active
        ),
        (2, 2, 0)
    );
    assert_eq!(metrics.output_rows_total, 2);
    assert_eq!(metrics.scanned_rows_total, output.scanned_rows as u64);
    assert!(db.metrics().unwrap().query_result_memory.used > before);
    drop(output);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
    q.snapshot_seq = None;
    let native = db
        .query(
            "tenant-a",
            &query_request("MATCH (r:Resource) RETURN COUNT(*)", 1),
        )
        .unwrap();
    assert_eq!(
        number(&db.query_sql("tenant-a", &q).await.unwrap()),
        native.rows[0]["count"].as_i64().unwrap()
    );
    drop(native);
    q.max_scan_rows = 5;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    let metrics = db.metrics().unwrap().query_operations.sql;
    assert_eq!(
        (metrics.started_total, metrics.failed_total, metrics.active),
        (4, 1, 0)
    );
    q.max_scan_rows = 1;
    q.sql = r#"SELECT "attr.price" FROM resources WHERE id = 'query-access-003'"#.into();
    q.resource_attributes
        .insert("price".into(), SqlAttribute::Int64);
    let one = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&one), one.scanned_rows), (3, 1));
    drop(one);
    assert!(
        db.query_sql("tenant-b", &q)
            .await
            .unwrap()
            .batches()
            .is_empty()
    );
    let mut owned = q.clone();
    owned.sql = owned.sql.replace("003", "009");
    assert_eq!(
        number(&db.query_sql("tenant-b", &owned).await.unwrap()),
        400
    );
    assert!(
        db.query_sql("tenant-a", &owned)
            .await
            .unwrap()
            .batches()
            .is_empty()
    );
    q.valid_time = Some(-1);
    assert!(
        db.query_sql("tenant-a", &q)
            .await
            .unwrap()
            .batches()
            .is_empty()
    );
    q.valid_time = Some(1);
    q.resource_attributes
        .insert("price".into(), SqlAttribute::Boolean);
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.snapshot_seq = Some(u64::MAX);
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
}

#[tokio::test]
async fn snapshot_join_uses_one_shared_scan_budget_and_valid_time() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    write(&db, "tenant-a", 0, 10);
    let observation = db
        .ingest("tenant-a", "link", relationship_observation(0))
        .unwrap();
    assert_eq!(observation.claim_ids.len(), 1);
    let mut q = request(
        "SELECT count(*) FROM claims c JOIN resources r ON r.id=c.subject WHERE c.confidence > 0.5",
    );
    q.max_scan_rows = 2;
    let output = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&output), output.scanned_rows), (1, 2));
    drop(output);
    q.max_scan_rows = 1;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 2;
    q.valid_time = Some(-5);
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 0);
    q.valid_time = Some(1);
    q.snapshot_seq = Some(observation.commit_seq - 1);
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 0);
    drop(db);
    let db = database(dir.path());
    q.snapshot_seq = None;
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 1);
}

#[tokio::test]
async fn captured_sources_stay_fixed_across_writes_and_release_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    write(&db, "tenant-a", 1, 1);
    let before = db.metrics().unwrap().query_result_memory.used;
    let limits = sql::Limits::default();
    let read = Read::capture(
        db.clone(),
        (TenantId::parse("tenant-a").unwrap(), None, None),
        1,
        Instant::now(),
        limits,
        100,
    )
    .unwrap();
    let table = Relation::table(read, EntityKind::Resource, &BTreeMap::new()).unwrap();
    write(&db, "tenant-a", 2, 2);
    let result = sql::query("SELECT count(*) FROM resources", vec![table], limits)
        .await
        .unwrap();
    assert_eq!(
        result.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
    assert_eq!(
        number(
            &db.query_sql("tenant-a", &request("SELECT count(*) FROM resources"))
                .await
                .unwrap()
        ),
        2
    );
}

#[tokio::test]
async fn sql_retrieval_uses_native_ranking_evidence_and_snapshot() {
    use arrow_array::{BooleanArray, StringArray};
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let first = db
        .ingest("tenant-a", "first", crate::engine::tests::input())
        .unwrap();
    let mut next = crate::engine::tests::input();
    next.subject = "entity:b".into();
    next.object = TypedValue::Resource("entity:c".into());
    next.evidence.artifact_uri = "urn:next".into();
    next.text = "follows".into();
    next.embedding = vec![];
    db.ingest("tenant-a", "next", next).unwrap();
    let retrieval = RetrievalRequest {
        query: "knowledge graph".into(),
        query_vector: vec![1.0, 0.0],
        valid_time: Some(1),
        deadline_ms: 30_000,
        ..Default::default()
    };
    let expected = db.retrieve("tenant-a", &retrieval).unwrap();
    assert!(!expected.facts.is_empty());
    let mut q = request(
        "SELECT id,fulltext,vector_exact,graph_proximity FROM retrieval_hits ORDER BY hit_rank",
    );
    q.retrieval = Some(retrieval);
    let calls = || db.metrics.queries.load(Ordering::Relaxed);
    let before = calls();
    let mut unused = q.clone();
    unused.sql = "SELECT missing FROM retrieval_hits".into();
    assert!(db.query_sql("tenant-a", &unused).await.is_err());
    unused.sql = "SELECT 1".into();
    assert!(
        db.query_sql("tenant-a", &unused)
            .await
            .unwrap()
            .retrieval
            .is_none()
    );
    unused.retrieval.as_mut().unwrap().max_candidates = 0;
    assert!(db.query_sql("tenant-a", &unused).await.is_err());
    assert_eq!(calls(), before);
    let result = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(calls(), before + 1);
    let info = result.retrieval.as_ref().unwrap();
    assert_eq!(info.hits, expected.facts.len());
    assert_eq!(info.evidence, expected.evidence.len());
    assert_eq!(info.truncated, expected.truncated);
    assert_eq!(result.snapshot_seq, expected.snapshot_seq);
    let batch = &result.batches()[0];
    assert_eq!(batch.num_rows(), expected.facts.len());
    for (i, f) in expected.facts.iter().enumerate() {
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(i),
            f.claim.id
        );
        for (column, channel) in [(1, "fulltext"), (2, "vector_exact"), (3, "graph_proximity")] {
            assert_eq!(
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(i),
                f.channels.iter().any(|c| c == channel)
            );
        }
    }
    let mut page = q.clone();
    page.sql = "SELECT hit_rank,id FROM retrieval_hits ORDER BY hit_rank LIMIT 1".into();
    let count = calls();
    let top = db.query_sql("tenant-a", &page).await.unwrap();
    assert_eq!(calls(), count + 1);
    assert_eq!(top.retrieval, result.retrieval);
    assert_eq!(top.snapshot_seq, result.snapshot_seq);
    assert_eq!(top.batches()[0].num_rows(), 1);
    assert_eq!(
        top.batches()[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        expected.facts[0].claim.id
    );
    drop(result);
    let mut narrow = q.clone();
    narrow.max_scan_rows = 1;
    narrow.retrieval.as_mut().unwrap().max_candidates = 1;
    for statement in [
        "SELECT count(*) FROM retrieval_hits h JOIN claims c ON c.id=h.id",
        "SELECT count(*) FROM retrieval_hits h JOIN claim_evidence e ON e.claim_id=h.id JOIN claims c ON c.id=e.claim_id",
        "SELECT count(*) FROM claims c JOIN claim_evidence e ON e.claim_id=c.id",
    ] {
        narrow.sql = statement.into();
        let before = calls();
        let selected = db.query_sql("tenant-a", &narrow).await.unwrap();
        assert_eq!(calls(), before + 1);
        assert_eq!(number(&selected), 1);
        assert_eq!(
            (selected.scanned_rows, selected.scan_metrics.point_scans),
            (1, 1)
        );
        drop(selected);
        let empty = db.query_sql("tenant-b", &narrow).await.unwrap();
        assert_eq!((number(&empty), empty.scanned_rows), (0, 0));
    }
    q.sql="SELECT count(*) FROM retrieval_hits h JOIN claim_evidence e ON e.claim_id=h.id WHERE e.artifact_uri='urn:test'".into();
    q.snapshot_seq = Some(first.commit_seq);
    let before = calls();
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 1);
    assert_eq!(number(&db.query_sql("tenant-b", &q).await.unwrap()), 0);
    assert_eq!(calls(), before + 2);
    q.retrieval.as_mut().unwrap().max_candidates = 1;
    let limited = db.query_sql("tenant-a", &q).await.unwrap();
    assert!(limited.retrieval.as_ref().unwrap().truncated);
    drop(limited);
    q.retrieval.as_mut().unwrap().max_evidence = 0;
    let none = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(number(&none), 0);
    assert_eq!(none.retrieval.as_ref().unwrap().hits_without_evidence, 1);
    drop(none);
    q.retrieval.as_mut().unwrap().snapshot_seq = Some(first.commit_seq + 1);
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.retrieval.as_mut().unwrap().snapshot_seq = None;
    q.retrieval.as_mut().unwrap().mode = RetrievalMode::BestEffort;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.retrieval = None;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
}

#[tokio::test]
async fn sql_identity_membership_requires_only_distinct_authority_probes() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for i in 0..9 {
        write(&db, "tenant-a", i, i as i64);
    }
    let q = request(
        "SELECT count(*) FROM resources WHERE id IN ('query-access-007', 'query-access-001', 'query-access-007', 'query-access-004')",
    );
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(number(&out), 3);
    assert_eq!(out.scanned_rows, 3);
}

#[tokio::test]
async fn sql_range_and_membership_follow_catalog_and_fall_back_at_history() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let mut q = request("");
    q.resource_attributes
        .insert("price".into(), SqlAttribute::Int64);
    for i in 0..32 {
        write(&db, "tenant-a", i, i as i64);
    }
    let head = db.metrics().unwrap().commit_seq;
    write(&db, "tenant-b", 51, 15);
    let baseline = db.metrics().unwrap().query_result_memory.used;
    for (condition, expected) in [
        (r#""attr.price" BETWEEN 14 AND 17"#, 4),
        (r#""attr.price" IN (3,21,3,25)"#, 3),
        (r#"15 = "attr.price""#, 1),
        (r#""attr.price" > 99"#, 0),
    ] {
        q.sql = format!("SELECT count(*) FROM resources WHERE {condition}");
        q.snapshot_seq = None;
        let started = Instant::now();
        let output = db.query_sql("tenant-a", &q).await.unwrap();
        let scan = output.scan_metrics;
        println!(
            "{condition} indexed {:?} rows={} {scan:?}",
            started.elapsed(),
            output.scanned_rows
        );
        assert_eq!(number(&output), expected);
        assert_eq!(scan.index_scans, 1, "{condition}");
        assert_eq!(output.scanned_rows, expected as usize);
        assert_eq!(scan.authority_batches, (expected as usize).div_ceil(2));
        drop(output);
        q.snapshot_seq = Some(head);
        let full = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(number(&full), expected);
        assert_eq!(
            (full.scanned_rows, full.scan_metrics.ordered_scans),
            (32, 1)
        );
    }
    q.snapshot_seq = None;
    q.sql = r#"SELECT count(*) FROM resources WHERE "attr.price" = 15"#.into();
    assert_eq!(number(&db.query_sql("tenant-b", &q).await.unwrap()), 1);
    q.max_scan_rows = 1;
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 1);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
    q.max_scan_rows = 100;
    let attrs = BTreeMap::from([("price".into(), "15".into())]);
    db.upsert_resource("tenant-a", "wrong-type", &resource_request(44, attrs))
        .unwrap();
    // A numeric lookup must not silently hide a text value.
    q.sql = r#"SELECT count(*) FROM resources WHERE "attr.price" = 12"#.into();
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[tokio::test]
async fn count_and_fetch_keep_bitemporal_visibility_and_residuals() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for i in 0..7 {
        write(&db, "tenant-a", i, i as i64);
    }
    let mut q = request("SELECT count(*) FROM resources");
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&out), out.scan_metrics.count_only_rows), (7, 7));
    assert_eq!(out.scan_metrics.authority_batches, 4);
    drop(out);
    q.valid_time = Some(-1);
    let none = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&none), none.scan_metrics.count_only_rows), (0, 0));
    drop(none);
    q.valid_time = Some(1);
    q.sql = "SELECT id FROM resources LIMIT 1".into();
    q.max_scan_rows = 1;
    let one = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((one.batches()[0].num_rows(), one.scanned_rows), (1, 1));
    drop(one);
    q.sql = "SELECT id FROM resources ORDER BY id DESC LIMIT 1".into();
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 7;
    q.sql = "SELECT count(*) FROM resources WHERE id='query-access-000' OR version=1".into();
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 7);
}

/// Standalone diagnostic. Use --exact --ignored --nocapture in an isolated
/// process. Linux process I/O counters also count the observation itself.
#[tokio::test]
#[ignore = "standalone SQL and native read comparison"]
async fn compare_native_and_sql_reads() {
    fn io() -> [u64; 4] {
        let Ok(text) = std::fs::read_to_string("/proc/self/io") else {
            return [0; 4];
        };
        ["syscr: ", "rchar: ", "read_bytes: ", "write_bytes: "].map(|key| {
            text.lines()
                .find_map(|line| line.strip_prefix(key))
                .unwrap()
                .parse()
                .unwrap()
        })
    }

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    for i in 0..96 {
        write(&db, "tenant-a", i, i as i64);
    }
    let head = db.metrics().unwrap().commit_seq;
    let indexed = query_request(
        "MATCH (r:Resource) WHERE r.attr.price >= 14 AND r.attr.price <= 17 RETURN COUNT(*)",
        1,
    );
    let app = query_request("MATCH (r:Resource) RETURN r.attr.price LIMIT 100", 1);
    let mut sql = request(r#"SELECT count(*) FROM resources WHERE "attr.price" BETWEEN 14 AND 17"#);
    sql.snapshot_seq = Some(head);
    sql.resource_attributes
        .insert("price".into(), SqlAttribute::Int64);
    let mut full = sql.clone();
    full.sql =
        r#"SELECT count(*) FROM resources WHERE coalesce("attr.price", -1) BETWEEN 14 AND 17"#
            .into();
    let mut times: [Vec<u128>; 4] = Default::default();
    let mut counters = [[0_u64; 4]; 4];
    let mut candidates = [0; 4];
    for round in 0..=100 {
        for offset in 0..4 {
            let i = (round + offset) % 4;
            let before = io();
            let start = Instant::now();
            let (count, snapshot, scanned) = if i < 2 {
                let out = db
                    .query("tenant-a", if i == 0 { &indexed } else { &app })
                    .unwrap();
                let count = if i == 0 {
                    out.rows[0]["count"].as_i64().unwrap()
                } else {
                    assert_eq!(out.rows.len(), 96);
                    out.rows
                        .iter()
                        .filter(|row| (14..=17).contains(&row["attr.price"].as_i64().unwrap()))
                        .count() as i64
                };
                (count, out.snapshot_seq, out.plan.scanned_rows.unwrap())
            } else {
                let out = db
                    .query_sql("tenant-a", if i == 2 { &full } else { &sql })
                    .await
                    .unwrap();
                assert_eq!(out.scan_metrics.index_scans, usize::from(i == 3));
                (number(&out), out.snapshot_seq, out.scanned_rows)
            };
            let elapsed = start.elapsed();
            let after = io();
            assert_eq!((count, snapshot), (4, head));
            if round > 0 {
                times[i].push(elapsed.as_micros());
                candidates[i] += scanned;
                for j in 0..4 {
                    counters[i][j] += after[j].saturating_sub(before[j]);
                }
            }
        }
    }
    for (i, name) in ["native", "application", "sql_full", "sql_index"]
        .iter()
        .enumerate()
    {
        let samples = &mut times[i];
        samples.sort_unstable();
        println!(
            "{name} n=100 p50_us={} p95_us={} p99_us={} total_candidates={} total_io={:?}",
            samples[49], samples[94], samples[98], candidates[i], counters[i]
        );
    }
    assert_eq!((candidates[2], candidates[3]), (9600, 400));
}

#[tokio::test]
async fn sql_intersection_prefix_nulls_and_integer_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for n in 0..100 {
        let first = if n < 20 { "selected" } else { "other" };
        let second = if n == 0 || (20..39).contains(&n) {
            "selected"
        } else {
            "other"
        };
        let mut attrs = BTreeMap::from([
            ("first".into(), first.into()),
            ("second".into(), second.into()),
            ("number".into(), ((1_u64 << 53) + n as u64).into()),
        ]);
        match n {
            6 => {
                attrs.insert("label".into(), "知识库".into());
            }
            7 => {
                attrs.insert("label".into(), "知识图谱".into());
            }
            8 => {
                attrs.insert("label".into(), serde_json::Value::Null);
            }
            _ => {}
        }
        db.upsert_resource(
            "tenant-a",
            &format!("attrs-{n}"),
            &resource_request(n, attrs),
        )
        .unwrap();
    }
    let mut q = request(
        r#"SELECT count(*) FROM resources WHERE "attr.first"='selected' AND "attr.second"='selected'"#,
    );
    q.resource_attributes = BTreeMap::from([
        ("first".into(), SqlAttribute::Utf8),
        ("second".into(), SqlAttribute::Utf8),
        ("label".into(), SqlAttribute::Utf8),
        ("number".into(), SqlAttribute::UInt64),
    ]);
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(
        (number(&out), out.scanned_rows, out.scan_metrics.index_paths),
        (1, 1, 2)
    );
    drop(out);
    q.sql = r#"SELECT count(*) FROM resources WHERE "attr.label" LIKE '知识%'"#.into();
    let prefix = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&prefix), prefix.scanned_rows), (2, 2));
    drop(prefix);
    for (condition, expected) in [
        (r#""attr.label" IS NULL"#, 98),
        (r#""attr.label" IN ('知识库', NULL)"#, 1),
        (r#""attr.label" NOT IN ('知识库', NULL)"#, 0),
        (r#""attr.number" > 9007199254741089"#, 2),
        (r#""attr.number" = 9007199254740993"#, 1),
        (
            r#""attr.number" BETWEEN 9007199254740992 AND 9007199254740993"#,
            2,
        ),
    ] {
        q.sql = format!("SELECT count(*) FROM resources WHERE {condition}");
        let out = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(number(&out), expected, "{condition}");
    }
}

#[tokio::test]
async fn sql_claim_exact_and_membership_recheck_visibility_and_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for n in 0..12 {
        db.ingest(
            "tenant-a",
            &format!("claim-{n}"),
            relationship_observation(n),
        )
        .unwrap();
    }
    for (condition, expected) in [
        ("subject = 'query-access-001'", 1),
        ("subject IN ('query-access-003', 'query-access-008')", 2),
    ] {
        let mut q = request(&format!("SELECT count(*) FROM claims WHERE {condition}"));
        let out = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(
            (number(&out), out.scanned_rows, out.scan_metrics.index_paths),
            (expected, expected as usize, 1)
        );
        drop(out);
        assert_eq!(number(&db.query_sql("tenant-b", &q).await.unwrap()), 0);
        q.valid_time = Some(-1);
        assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 0);
    }
}

#[tokio::test]
async fn scalar_sql_uses_the_synchronized_hybrid_handle_while_bm25_is_active() {
    use crate::model::{IndexActivationRequest, IndexBuildRequest};

    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let input = |n| {
        let mut row = relationship_observation(n);
        row.embedding = vec![1.0, 0.0];
        row
    };
    for n in 0..16 {
        db.ingest("tenant-a", &format!("claim-{n}"), input(n))
            .unwrap();
    }
    db.ingest("tenant-b", "other", input(1)).unwrap();
    let activate = |index: &str, provider: &str, config| {
        let build = db
            .build_index_generation(
                "system",
                &format!("build-{index}"),
                &IndexBuildRequest {
                    index_id: index.into(),
                    provider: provider.into(),
                    config,
                },
            )
            .unwrap();
        db.activate_index_generation(
            "system",
            index,
            &format!("activate-{index}"),
            &IndexActivationRequest {
                generation: build.version,
                expected_active_generation: None,
            },
        )
        .unwrap();
    };
    activate("claim-fulltext", "builtin.bm25", serde_json::json!({}));
    let mut q = request("SELECT COUNT(*) FROM claims WHERE subject = 'query-access-001'");
    q.max_scan_rows = 8;
    let response = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(
        (
            number(&response),
            response.scanned_rows,
            response.scan_metrics.index_paths
        ),
        (1, 1, 1)
    );
    drop(response);
    // Neither dedicated provider advertises Exact. Do not pretend a stale
    // scalar route survived, and never return a partial count on exhaustion.
    activate(
        "claim-vector",
        "builtin.ann",
        serde_json::json!({"dimension":2}),
    );
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    let fallback = db.query_sql("tenant-a", &request(&q.sql)).await.unwrap();
    assert_eq!(
        (number(&fallback), fallback.scan_metrics.index_paths),
        (1, 0)
    );
}

fn series(out: &SqlResponse) -> Vec<(i64, i64)> {
    out.batches()
        .iter()
        .flat_map(|batch| {
            let times = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows()).map(move |i| (times.value(i), counts.value(i)))
        })
        .collect()
}

#[tokio::test]
async fn visibility_operator_agrees_with_native_time_travel_after_correction_and_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for (n, from, to) in [(1, -5, Some(3)), (2, 0, Some(7)), (3, 5, None)] {
        let mut input = relationship_observation(n);
        input.valid_from = from;
        input.valid_to = to;
        db.ingest("tenant-a", &format!("fact-{n}"), input).unwrap();
        let mut attrs = BTreeMap::from([("valid_from".into(), from.into())]);
        if let Some(to) = to {
            attrs.insert("valid_to".into(), to.into());
        }
        db.upsert_resource("tenant-a", &format!("r-{n}"), &resource_request(n, attrs))
            .unwrap();
    }
    db.upsert_resource("tenant-b", "other", &resource_request(42, BTreeMap::new()))
        .unwrap();
    let historical = db.metrics().unwrap().commit_seq;
    db.checkpoint().unwrap();
    let mut corrected = resource_request(1, BTreeMap::from([("valid_from".into(), 4.into())]));
    corrected.expected_version = Some(1);
    db.upsert_resource("tenant-a", "correction", &corrected)
        .unwrap();
    db.delete_resource(
        "tenant-a",
        "query-access-002",
        "delete",
        &DeleteRequest {
            expected_version: 1,
            reason: "test".into(),
        },
    )
    .unwrap();
    let current = db.metrics().unwrap().commit_seq;
    drop(db);
    let db = database(dir.path());
    for snapshot in [historical, current] {
        for (table, label) in [("resources", "Resource"), ("claims", "Claim")] {
            let mut q = request(&format!(
                "SELECT * FROM cdb_visible_counts('{table}', -7, 11, 2) ORDER BY valid_time_ms"
            ));
            q.snapshot_seq = Some(snapshot);
            q.valid_time = Some(800);
            let out = db.query_sql("tenant-a", &q).await.unwrap();
            let values = series(&out);
            assert_eq!(values.len(), 9);
            assert_eq!(out.snapshot_seq, snapshot);
            assert!(out.scanned_rows <= 3);
            assert!(out.scan_metrics.authority_batches <= 2);
            let visited = out.scanned_rows;
            drop(out);
            for (i, (at, count)) in values.into_iter().enumerate() {
                assert_eq!(at, -7 + 2 * i as i64);
                let native = db
                    .query(
                        "tenant-a",
                        &query_request(
                            &format!(
                                "MATCH (v:{label}) AS OF SYSTEM TIME {snapshot} RETURN COUNT(*)"
                            ),
                            at,
                        ),
                    )
                    .unwrap();
                assert_eq!(
                    native.rows[0]["count"].as_i64(),
                    Some(count),
                    "{table} at {at}, commit {snapshot}"
                );
            }
            println!("{table} snapshot={snapshot} points=9 authority_candidates={visited}");
            let other = db.query_sql("tenant-b", &q).await.unwrap();
            let expected = i64::from(table == "resources");
            assert!(series(&other).iter().all(|(_, v)| *v == expected));
        }
    }
}

#[tokio::test]
async fn visibility_shares_scan_budget_and_never_limits_inputs_to_output_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for n in 0..5 {
        write(&db, "tenant-a", n, n as i64);
    }
    let before = db.metrics().unwrap().query_result_memory.used;
    let mut q = request("SELECT max(visible_count) FROM cdb_visible_counts('resources',-5,100,1)");
    q.max_rows = 1;
    q.max_scan_rows = 5;
    let output = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(
        (
            number(&output),
            output.scanned_rows,
            output.scan_metrics.authority_batches
        ),
        (5, 5, 3)
    );
    drop(output);
    q.sql = "SELECT visible_count FROM cdb_visible_counts('resources', 0, 5, 1) LIMIT 1".into();
    q.max_scan_rows = 4;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.sql = "SELECT count(*) FROM cdb_visible_counts('resources', 0, 5, 1) a JOIN cdb_visible_counts('resources', 0, 5, 1) b ON a.valid_time_ms=b.valid_time_ms".into();
    q.max_scan_rows = 9;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 10;
    let joined = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&joined), joined.scanned_rows), (5, 10));
    drop(joined);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
}

#[tokio::test]
async fn visibility_concurrent_cold_grids_share_one_complete_scan() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for i in 0..40 {
        write(&db, "tenant-a", i, i as i64);
    }
    let mut q = request("SELECT max(visible_count) FROM cdb_visible_counts('resources',-1,10,1)");
    q.max_scan_rows = 39;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 40;
    let mut other = q.clone();
    other.sql = "SELECT sum(visible_count) FROM cdb_visible_counts('resources',-5,10,5)".into();
    let (first, second) = tokio::join!(
        db.query_sql("tenant-a", &q),
        db.query_sql("tenant-a", &other)
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!((number(&first), number(&second)), (40, 80));
    assert_eq!(first.scanned_rows + second.scanned_rows, 40);
    assert_eq!(
        first.scan_metrics.temporal_hits + second.scan_metrics.temporal_hits,
        1
    );
}

#[tokio::test]
async fn visibility_layers_share_grids_patch_distinct_keys_and_pin_history() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for i in 0..34 {
        write(&db, "tenant-a", i, i as i64);
    }
    let original = db.metrics().unwrap().commit_seq;
    let mut q =
        request("SELECT * FROM cdb_visible_counts('resources', -1, 2, 1) ORDER BY valid_time_ms");
    q.max_scan_rows = 33;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 34;
    let cold = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(cold.scanned_rows, 34);
    assert_eq!(series(&cold), vec![(-1, 0), (0, 34), (1, 34)]);
    drop(cold);
    q.max_scan_rows = 1;
    q.sql = "SELECT * FROM cdb_visible_counts('resources', -2, 5, 2) ORDER BY valid_time_ms".into();
    let hit = db.query_sql("tenant-a", &q).await.unwrap();
    let initial = vec![(-2, 0), (0, 34), (2, 34), (4, 34)];
    assert_eq!(series(&hit), initial);
    assert_eq!(
        (
            hit.scanned_rows,
            hit.scan_metrics.authority_batches,
            hit.scan_metrics.temporal_hits
        ),
        (0, 0, 1)
    );
    drop(hit);
    write(&db, "tenant-b", 91, 1);
    let other = db.query_sql("tenant-b", &q).await.unwrap();
    assert_eq!(series(&other), vec![(-2, 0), (0, 1), (2, 1), (4, 1)]);
    drop(other);
    let same = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(
        (same.scanned_rows, same.scan_metrics.temporal_updates),
        (0, 1)
    );
    assert_eq!(series(&same), initial);
    drop(same);
    for version in 1..=2 {
        let mut r = resource_request(
            1,
            BTreeMap::from([
                ("valid_from".into(), (-2).into()),
                ("valid_to".into(), (version as i64).into()),
            ]),
        );
        r.expected_version = Some(version);
        db.upsert_resource("tenant-a", &format!("update-{version}"), &r)
            .unwrap();
    }
    db.delete_resource(
        "tenant-a",
        "query-access-002",
        "delete",
        &DeleteRequest {
            expected_version: 1,
            reason: "test".into(),
        },
    )
    .unwrap();
    write(&db, "tenant-a", 45, 42);
    q.max_scan_rows = 5;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 6;
    let patch = db.query_sql("tenant-a", &q).await.unwrap();
    let expected = vec![(-2, 1), (0, 34), (2, 33), (4, 33)];
    assert_eq!(series(&patch), expected);
    assert_eq!(
        (
            patch.scanned_rows,
            patch.scan_metrics.authority_batches,
            patch.scan_metrics.temporal_updates
        ),
        (6, 2, 1)
    );
    let resources = sql::VisibilityDomain::Resources;
    let previous = db
        .visibility_cache
        .latest("tenant-a", resources, patch.snapshot_seq)
        .unwrap();
    drop(patch);
    write(&db, "tenant-b", 92, 2);
    q.max_scan_rows = 1;
    let advanced = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(series(&advanced), expected);
    assert_eq!(
        (
            advanced.scanned_rows,
            advanced.scan_metrics.authority_batches,
            advanced.scan_metrics.temporal_updates
        ),
        (0, 0, 1)
    );
    let next = db
        .visibility_cache
        .latest("tenant-a", resources, advanced.snapshot_seq)
        .unwrap();
    assert!(next.snapshot > previous.snapshot);
    assert!(next.shares_patched_layers(&previous));
    drop((advanced, previous, next));
    q.snapshot_seq = Some(original);
    q.max_scan_rows = 1;
    let history = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(series(&history), initial);
    assert_eq!(history.scanned_rows, 0);
    drop(history);
    q.snapshot_seq = None;
    drop(db);
    let db = database(dir.path());
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.max_scan_rows = 50;
    let reread = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(series(&reread), expected);
    assert!(reread.scanned_rows >= 34);
}

#[tokio::test]
async fn direct_typed_columns_preserve_nulls_precision_and_governance() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let values = BTreeMap::from([
        ("label".into(), serde_json::json!("中文✓")),
        ("flag".into(), true.into()),
        ("cost".into(), (-1).into()),
        ("weight".into(), 0.25.into()),
        ("serial".into(), 9_007_199_254_740_993_u64.into()),
    ]);
    for i in 0..3 {
        let attrs = match i {
            0 => values.clone(),
            1 => BTreeMap::from([("label".into(), serde_json::Value::Null)]),
            _ => BTreeMap::new(),
        };
        db.upsert_resource(
            "tenant-a",
            &format!("seed-{i}"),
            &resource_request(i, attrs.clone()),
        )
        .unwrap();
        let mut item = relationship_observation(i);
        item.attributes = attrs;
        db.ingest("tenant-a", &format!("c-{i}"), item).unwrap();
    }
    let mut q = request("");
    q.resource_attributes = BTreeMap::from([
        ("label".into(), SqlAttribute::Utf8),
        ("flag".into(), SqlAttribute::Boolean),
        ("cost".into(), SqlAttribute::Int64),
        ("weight".into(), SqlAttribute::Float64),
        ("serial".into(), SqlAttribute::UInt64),
    ]);
    q.claim_attributes = q.resource_attributes.clone();
    let used = db.metrics().unwrap().query_result_memory.used;
    for table in ["claims", "resources"] {
        q.sql = format!(
            r#"SELECT id, "attr.label", "attr.flag", "attr.cost", "attr.weight", "attr.serial" FROM {table} ORDER BY "attr.label" ASC NULLS LAST, id"#
        );
        let direct = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(direct.scan_metrics.direct_rows, 3);
        let extra = if table == "claims" {
            "subject"
        } else {
            "version"
        };
        q.sql = q.sql.replace("SELECT id,", &format!("SELECT {extra}, id,"));
        let reference = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(reference.scan_metrics.direct_rows, 0);
        let left = &direct.batches()[0];
        let right = &reference.batches()[0];
        assert_eq!(left.num_rows(), 3);
        for col in 0..6 {
            assert_eq!(left.column(col), right.column(col + 1));
        }
        assert_eq!(left.column(1).null_count(), 2);
        assert_eq!(
            left.column(5)
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
                .unwrap()
                .value(0),
            9_007_199_254_740_993
        );
    }
    q.sql = r#"SELECT "attr.serial" FROM resources"#.into();
    for ty in [SqlAttribute::Float64, SqlAttribute::Boolean] {
        q.resource_attributes.insert("serial".into(), ty);
        assert!(db.query_sql("tenant-a", &q).await.is_err());
    }
    assert_eq!(db.metrics().unwrap().query_result_memory.used, used);
}

#[tokio::test]
async fn native_cardinality_and_ordered_prefix_preserve_exact_sql_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    for i in (0..35).rev() {
        write(&db, "tenant-a", i, i as i64);
    }
    let history = db.metrics().unwrap().commit_seq;
    db.delete_resource(
        "tenant-a",
        "query-access-000",
        "retired",
        &DeleteRequest {
            expected_version: 1,
            reason: "test".into(),
        },
    )
    .unwrap();
    let mut q = request("SELECT count(*) AS n FROM resources r");
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!(out.batches()[0].schema().field(0).name(), "n");
    assert_eq!(
        (
            number(&out),
            out.scan_metrics.native_counts,
            out.scanned_rows
        ),
        (34, 1, 35)
    );
    drop(out);
    q.max_scan_rows = 1;
    for (time, expected) in [(i64::MIN, 0), (0, 34), (i64::MAX, 34)] {
        q.valid_time = Some(time);
        let warm = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(
            (
                number(&warm),
                warm.scan_metrics.temporal_hits,
                warm.scanned_rows
            ),
            (expected, 1, 0)
        );
    }
    q.max_scan_rows = 35;
    for (sql, n) in [
        ("SELECT COUNT(NULL) FROM resources", 0),
        ("SELECT COUNT(system_to) FROM resources", 0),
        ("SELECT COUNT(DISTINCT version) FROM resources", 1),
        ("SELECT COUNT(*) FROM resources WHERE version=2", 0),
        (
            "SELECT COUNT(*) FROM (SELECT id FROM resources LIMIT 2) r",
            2,
        ),
    ] {
        q.sql = sql.into();
        let normal = db.query_sql("tenant-a", &q).await.unwrap();
        assert_eq!(
            (number(&normal), normal.scan_metrics.native_counts),
            (n, 0),
            "{sql}"
        );
    }
    q.sql = "SELECT r.id FROM resources r ORDER BY r.id ASC LIMIT 2 OFFSET 1".into();
    for (seq, scanned, first) in [
        (None, 4, "query-access-002"),
        (Some(history), 3, "query-access-001"),
    ] {
        q.snapshot_seq = seq;
        q.max_scan_rows = scanned;
        let top = db.query_sql("tenant-a", &q).await.unwrap();
        let ids = top.batches()[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), first);
        assert_eq!(top.batches()[0].num_rows(), 2);
        assert_eq!(
            (top.scanned_rows, top.scan_metrics.bounded_scans),
            (scanned, 1)
        );
    }
    for sql in [
        "SELECT id FROM resources ORDER BY id DESC LIMIT 2",
        "SELECT version AS id FROM resources ORDER BY id LIMIT 2",
        "SELECT id FROM resources WHERE version=1 ORDER BY id LIMIT 2",
    ] {
        q.sql = sql.into();
        assert!(db.query_sql("tenant-a", &q).await.is_err(), "{sql}");
    }
}

mod analysis;
mod graphs;
