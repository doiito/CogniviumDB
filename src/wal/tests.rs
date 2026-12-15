use super::*;

#[test]
fn engine_wal_payload_preflight_accepts_the_limit_and_rejects_the_next_byte() {
    require_frame_payload_size(cognivium_wal::MAX_FRAME_PAYLOAD_BYTES).unwrap();
    let error = require_frame_payload_size(cognivium_wal::MAX_FRAME_PAYLOAD_BYTES + 1).unwrap_err();
    assert!(
        matches!(error, Error::InvalidInput(message) if message.contains("WAL frame payload limit"))
    );
}

#[test]
fn unsupported_durable_version_cannot_enter_an_old_writer_wal() {
    let source = tempfile::tempdir().unwrap();
    let db = crate::Database::open(crate::DatabaseConfig::new(source.path())).unwrap();
    let request = serde_json::from_str(
        r#"{"id":"version-gate","payload":{"kind":"resource","iri":"urn:version-gate","scope":"test"}}"#,
    )
    .unwrap();
    db.upsert_resource("t", "version-gate", &request).unwrap();
    drop(db);
    let mut record = verify_database(source.path()).unwrap().remove(0);
    let target = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(target.path()).unwrap();
    match &mut record {
        DurableRecord::Integration(record) => record.format_version = 2,
        _ => panic!("fixture must be an integration record"),
    }
    assert!(matches!(
        validate_record_size(&record),
        Err(Error::IncompatibleFormat(_))
    ));
    assert!(matches!(
        wal.append(&record),
        Err(Error::IncompatibleFormat(_))
    ));
    assert_eq!(wal.snapshot().head, 0);
    drop(wal);
    assert!(Wal::open(target.path()).unwrap().1.is_empty());
}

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

#[test]
fn decoded_range_visit_is_exact_cross_segment_and_preserves_callback_errors() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = crate::DatabaseConfig::new(source.path());
    config.wal.segment_bytes = 1024;
    let wal_config = config.wal.clone();
    let db = crate::Database::open(config).unwrap();
    for ordinal in 1..=6 {
        let request = serde_json::from_value(serde_json::json!({
            "id": format!("fixture-{ordinal}"),
            "payload": {
                "kind": "resource",
                "iri": format!("urn:fixture:{ordinal}"),
                "scope": "decoded-range"
            }
        }))
        .unwrap();
        db.upsert_resource("tenant", &format!("write-{ordinal}"), &request)
            .unwrap();
    }
    drop(db);

    let range = cognivium_wal::WalCommitRange::new(2, 5).unwrap();
    let mut visited = Vec::new();
    let inspection = visit_record_range(source.path(), &wal_config, range, |record| {
        visited.push(record.commit_seq());
        Ok(())
    })
    .unwrap();
    assert_eq!(visited, vec![2, 3, 4, 5]);
    assert_eq!(inspection.first_commit_seq, 2);
    assert_eq!(inspection.last_commit_seq, 5);
    assert_eq!(inspection.record_count, 4);
    assert!(inspection.wal.manifest.sealed.len() >= 2);

    let error = visit_record_range(source.path(), &wal_config, range, |record| {
        if record.commit_seq() == 3 {
            return Err(Error::InvalidInput("stop decoded range".into()));
        }
        Ok(())
    })
    .unwrap_err();
    assert!(matches!(error, Error::InvalidInput(message) if message == "stop decoded range"));
}

#[test]
fn offline_canonical_append_preserves_exact_source_bytes_and_rejects_variants() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = crate::Database::open(crate::DatabaseConfig::new(source.path())).unwrap();
    let request = serde_json::from_str(
        r#"{"id":"canonical","payload":{"kind":"resource","iri":"urn:canonical","scope":"test"}}"#,
    )
    .unwrap();
    db.upsert_resource("tenant", "canonical", &request).unwrap();
    drop(db);
    let record = verify_database(source.path()).unwrap().remove(0);
    let canonical = serde_json::to_vec(&record).unwrap();

    let target = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let (mut wal, recovered) = Wal::open(target.path()).unwrap();
    assert!(recovered.is_empty());
    let mut scratch = vec![0_u8; 64 * 1024];
    wal.append_canonical_payload(1, &canonical, &mut scratch)
        .unwrap();
    assert_eq!(wal.snapshot().head, 1);

    let pretty = serde_json::to_vec_pretty(&record).unwrap();
    assert!(
        matches!(
            wal.append_canonical_payload(2, &pretty, &mut scratch),
            Err(Error::Corruption { .. })
        ),
        "noncanonical JSON must not be normalized into WAL"
    );
    let mut wrong_sequence = serde_json::to_value(&record).unwrap();
    wrong_sequence["commit_seq"] = serde_json::json!(2);
    let wrong_sequence = serde_json::to_vec(&wrong_sequence).unwrap();
    assert!(matches!(
        wal.append_canonical_payload(3, &wrong_sequence, &mut scratch),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(wal.snapshot().head, 1);
    drop(wal);

    let recovered = verify_database(target.path()).unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].commit_seq(), 1);
}
