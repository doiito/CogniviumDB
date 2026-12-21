use super::*;
use crate::engine::{DatabaseConfig, query_tests::query_request};

#[test]
fn rejection_classes_and_abandoned_observations_conserve_calls() {
    let ops = Operations::default();
    let errors = [
        Error::DeadlineExceeded,
        Error::CodedConflict {
            code: "BUDGET_EXCEEDED".into(),
            message: String::new(),
        },
        Error::Backpressure {
            code: "SQL_BUDGET".into(),
            message: String::new(),
        },
        crate::engine::query::query_budget_exceeded(),
        Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: String::new(),
        },
        Error::InvalidInput("untrusted budget error".into()),
    ];
    let guard = ops.start(Operation::Query, Instant::now(), 0);
    for error in &errors {
        ops.start(Operation::Query, Instant::now(), 0)
            .complete(Err(error));
    }
    assert_eq!(ops.snapshot(0).query.active, 1);
    drop(guard);
    let counters = ops.snapshot(0).query;
    assert_eq!(
        (
            counters.started_total,
            counters.active,
            counters.succeeded_total
        ),
        (7, 0, 0)
    );
    assert_eq!((counters.failed_total, counters.abandoned_total), (6, 1));
    assert_eq!(
        (
            counters.deadlines_total,
            counters.budget_exceeded_total,
            counters.backpressure_total
        ),
        (1, 3, 1)
    );
    assert_eq!(counters.latency_buckets.iter().sum::<u64>(), 7);
}

#[test]
fn bins_threshold_rate_limit_and_saturation() {
    let ops = Operations::default();
    for upper in UPPER_US {
        for us in [upper, upper + 1] {
            let mut guard = ops.start(Operation::Retrieval, Instant::now(), 100);
            guard.finish("success", Duration::from_micros(us));
        }
    }
    let c = &ops.retrieval;
    let snapshot = c.snapshot();
    assert_eq!(snapshot.latency_buckets, [1, 2, 2, 2, 2, 2, 1]);
    assert_eq!(snapshot.slow_total, 6);
    assert_eq!(snapshot.max_elapsed_micros, 1_000_001);
    c.elapsed_us.store(u64::MAX - 1, Relaxed);
    c.output.store(u64::MAX - 1, Relaxed);
    ops.start(
        Operation::Retrieval,
        Instant::now() - Duration::from_secs(1),
        0,
    )
    .complete(Ok(Work {
        output: 2,
        ..Default::default()
    }));
    let snapshot = c.snapshot();
    assert_eq!(snapshot.elapsed_micros_total, u64::MAX);
    assert_eq!(snapshot.output_rows_total, u64::MAX);
    assert_eq!(snapshot.slow_total, 6);
    let independent = &ops.query;
    assert!(independent.reserve_log(11));
    assert!(!independent.reserve_log(11 + LOG_PERIOD_MS - 1));
    assert!(independent.reserve_log(11 + LOG_PERIOD_MS));
}

#[test]
fn slow_event_has_no_query_error_or_parent_context() {
    use std::io::{Read, Seek};
    let mut bytes = tempfile::tempfile().unwrap();
    let ops = Operations::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .event_format(QuerySafeJson)
        .with_writer(bytes.try_clone().unwrap())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let _span = tracing::warn_span!("request", tenant = "secret-name").entered();
        tracing::warn!("ordinary event");
        let error = Error::InvalidInput("sensitive query".into());
        for _ in 0..2 {
            ops.start(
                Operation::Hybrid,
                Instant::now() - Duration::from_millis(2),
                1,
            )
            .complete(Err(&error));
        }
    });
    bytes.rewind().unwrap();
    let mut log = String::new();
    bytes.read_to_string(&mut log).unwrap();
    let (context, log) = log.split_once('\n').unwrap();
    assert!(context.contains("secret-name"));
    assert!(!log.contains("secret-name") && !log.contains("sensitive"));
    let event: serde_json::Value = serde_json::from_str(log).unwrap();
    assert_eq!(event["target"], "cogniviumdb::slow_query");
    let fields = &event["fields"];
    assert_eq!(fields.as_object().unwrap().len(), 4);
    assert_eq!(fields["operation"], "hybrid");
    assert_eq!(fields["status"], "error");
    assert_eq!(fields["message"], "slow query");
    assert!(fields["elapsed_micros"].as_u64().unwrap() >= 2000);
    assert_eq!(ops.snapshot(1).hybrid.slow_total, 2);
}

#[test]
fn native_success_and_validation_errors_preserve_existing_totals() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.slow_query_millis = 0;
    let db = Database::open(config).unwrap();
    let q = query_request("MATCH (r:Resource) RETURN COUNT(*)", 1);
    let result = db.query("tenant-a", &q).unwrap();
    let retrieval =
        serde_json::from_value(serde_json::json!({"query":"test","deadline_ms":30000})).unwrap();
    let bundle = db.retrieve("tenant-a", &retrieval).unwrap();
    let before = db.metrics().unwrap().queries_total;
    assert!(db.query("", &q).is_err());
    assert!(db.retrieve("", &retrieval).is_err());
    let snapshot = db.metrics().unwrap();
    assert_eq!(snapshot.queries_total, before);
    let ops = snapshot.query_operations;
    assert_eq!(ops.slow_query_millis, 0);
    assert_eq!(ops.query.output_rows_total, result.rows.len() as u64);
    assert_eq!(
        ops.query.scanned_rows_total,
        result.plan.scanned_rows.unwrap_or_default() as u64
    );
    assert_eq!(ops.retrieval.output_rows_total, bundle.facts.len() as u64);
    for c in [ops.query, ops.retrieval] {
        assert_eq!(
            (c.started_total, c.succeeded_total, c.failed_total, c.active),
            (2, 1, 1, 0)
        );
    }
}

#[test]
fn serial_and_concurrent_updates_account_for_all_work() {
    for workers in [1, 4] {
        let ops = Operations::default();
        let start = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    for _ in 0..25_000 {
                        ops.start(Operation::FrozenHybrid, Instant::now(), 1000)
                            .complete(Ok(Work {
                                output: 3,
                                scanned: 0,
                                index_work: 9,
                                index_io: 128,
                            }));
                    }
                });
            }
        });
        let n = workers * 25_000;
        eprintln!(
            "workers={workers} updates={n} wall_ns_per_call={}",
            start.elapsed().as_nanos() / u128::from(n)
        );
        let c = ops.frozen_hybrid.snapshot();
        assert_eq!((c.active, c.started_total, c.succeeded_total), (0, n, n));
        assert_eq!(c.latency_buckets.iter().sum::<u64>(), n);
        assert_eq!(
            (
                c.output_rows_total,
                c.index_work_total,
                c.index_io_bytes_total
            ),
            (n * 3, n * 9, n * 128)
        );
    }
}
