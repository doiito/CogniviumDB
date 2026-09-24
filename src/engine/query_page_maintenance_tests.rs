use super::*;
use cognivium_storage_local::{FaultAction, FaultPoint};

const PUBLICATION_POINTS: [FaultPoint; 9] = [
    FaultPoint::ManifestCreated,
    FaultPoint::ManifestWritten,
    FaultPoint::BeforeFileSync,
    FaultPoint::FileSynced,
    FaultPoint::BeforeReplace,
    FaultPoint::ManifestReplaced,
    FaultPoint::DirectorySynced,
    FaultPoint::BeforeInstall,
    FaultPoint::Installed,
];

fn resource(number: usize) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(format!("maintenance-page-{number:03}")),
        payload: ResourcePayload::Resource {
            iri: format!("urn:maintenance-page:{number}"),
            types: vec!["maintenance-page".into()],
            scope: "test".into(),
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

fn query() -> QueryRequest {
    QueryRequest {
        cypher: "MATCH (r:Resource) RETURN r.id LIMIT 4".into(),
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows: 4,
        max_scan_rows: 100,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 100,
        max_sort_rows: 100,
        deadline_ms: 10_000,
        consistency: "strict".into(),
    }
}

fn write(db: &Database, start: usize, end: usize) {
    for number in start..end {
        db.upsert_resource(
            "tenant-a",
            &format!("maintenance-page-write-{number}"),
            &resource(number),
        )
        .unwrap();
    }
}

fn begin(db: &Database) -> (Vec<serde_json::Value>, QueryPageResponse) {
    let request = query();
    let expected = db.query("tenant-a", &request).unwrap().rows;
    let first = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(request),
                continuation: None,
                page_rows: Some(1),
                execution: Some(QueryPageExecution::Streaming),
            },
        )
        .unwrap();
    assert!(!first.complete);
    (expected, first)
}

fn finish(db: &Database, expected: Vec<serde_json::Value>, first: QueryPageResponse) {
    let mut actual = first.rows;
    let mut continuation = first.continuation;
    while let Some(token) = continuation {
        let page = db
            .query_page(
                "tenant-a",
                &QueryPageRequest {
                    query: None,
                    continuation: Some(token),
                    page_rows: None,
                    execution: None,
                },
            )
            .unwrap();
        actual.extend(page.rows);
        continuation = page.continuation;
    }
    assert_eq!(actual, expected);
}

fn assert_fault_result<T, E>(
    action: FaultAction,
    point: FaultPoint,
    result: std::thread::Result<std::result::Result<T, E>>,
) {
    match action {
        FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
        FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
        FaultAction::Exit => unreachable!(),
    }
}

#[test]
fn streaming_snapshot_survives_every_checkpoint_publication_error_and_panic() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in PUBLICATION_POINTS {
            let directory = tempfile::tempdir().unwrap();
            let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
            write(&db, 0, 4);
            let (expected, first) = begin(&db);
            let faults = db.publication_faults();
            faults.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.checkpoint()));
            assert_fault_result(action, point, result);
            assert!(faults.was_triggered(), "{point:?}");
            finish(&db, expected, first);
        }
    }
}

#[test]
fn streaming_snapshot_survives_every_compaction_publication_error_and_panic() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in PUBLICATION_POINTS {
            let directory = tempfile::tempdir().unwrap();
            let mut config = DatabaseConfig::new(directory.path());
            config.storage.compaction_fan_in = 2;
            let db = Database::open(config).unwrap();
            write(&db, 0, 2);
            db.storage.flush_delta().unwrap();
            write(&db, 2, 4);
            let (expected, first) = begin(&db);
            let faults = db.publication_faults();
            // The first hit publishes the second L0 run; the second hit is the
            // compaction publication that this matrix targets.
            faults.arm(point, 2, action).unwrap();
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.storage.flush_delta()));
            assert_fault_result(action, point, result);
            assert!(faults.was_triggered(), "{point:?}");
            finish(&db, expected, first);
        }
    }
}
