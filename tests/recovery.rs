use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};

use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};
use cogniviumdb::{Database, DatabaseConfig};

fn input() -> ObservationInput {
    ObservationInput {
        subject: "entity:recovery".into(),
        predicate: "state".into(),
        object: TypedValue::String("durable".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_uri: "urn:test:recovery".into(),
            content_hash: "sha256:recovery".into(),
            locator: "byte:0".into(),
            trust: 1.0,
        },
        text: "recovery durable".into(),
        embedding: vec![1.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

#[test]
fn checksum_corruption_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    db.ingest("tenant", "one", input()).unwrap();
    drop(db);
    let path = dir.path().join("wal/WAL-000001.log");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(20)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    assert!(Database::open(DatabaseConfig::new(dir.path())).is_err());
}

#[test]
fn database_lock_prevents_two_writers() {
    let dir = tempfile::tempdir().unwrap();
    let _first = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    assert!(Database::open(DatabaseConfig::new(dir.path())).is_err());
}
