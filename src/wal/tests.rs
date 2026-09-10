use super::*;

#[test]
fn wal_record_decoder_cross_checks_every_physical_ordinal_not_only_last_head() {
    let source = tempfile::tempdir().unwrap();
    let db = crate::Database::open(crate::DatabaseConfig::new(source.path())).unwrap();
    let request = serde_json::from_str(
        r#"{"id":"fixture","payload":{"kind":"resource","iri":"urn:fixture","scope":"test"}}"#,
    )
    .unwrap();
    db.upsert_resource("t", "fixture", &request).unwrap();
    drop(db);
    let record = verify_database(source.path()).unwrap().remove(0);
    for sequences in [[0, 2], [2, 2], [1, 1], [2, 1]] {
        let directory = tempfile::tempdir().unwrap();
        let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
        for (index, seq) in sequences.into_iter().enumerate() {
            let mut value = serde_json::to_value(&record).unwrap();
            value["commit_seq"] = serde_json::json!(seq);
            wal.append(index as u64 + 1, &serde_json::to_vec(&value).unwrap())
                .unwrap();
        }
        drop(wal);
        assert_eq!(cognivium_wal::verify(directory.path()).unwrap().len(), 2);
        assert!(verify_database(directory.path()).is_err(), "{sequences:?}");
        assert!(Wal::open(directory.path()).is_err(), "{sequences:?}");
    }
}
