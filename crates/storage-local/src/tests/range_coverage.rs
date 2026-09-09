use super::*;
use cognivium_common::range_watermark::WatermarkBand;

fn band(start: Option<&str>, end: Option<&str>, seq: u64) -> WatermarkBand<ResourceId, CommitSeq> {
    WatermarkBand {
        start: start.map(|s| ResourceId::parse(s).unwrap()),
        end: end.map(|s| ResourceId::parse(s).unwrap()),
        watermark: CommitSeq(seq),
    }
}

#[test]
fn forged_v5_partitions_fail_closed_on_restart_and_backup() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    publish(
        &storage,
        1,
        &ResourceId::parse("a").unwrap(),
        "type",
        MutationOperation::Put,
        b"a",
    );
    storage.flush_delta().unwrap();
    let old = storage.read_state().unwrap().file_view.manifest.clone();
    let cases = vec![
        None,
        Some(vec![]),
        Some(vec![band(None, Some("m"), 0), band(Some("n"), None, 1)]), // hole
        Some(vec![band(None, Some("n"), 0), band(Some("m"), None, 1)]), // overlap
        Some(vec![band(None, Some("m"), 0), band(Some("m"), None, 0)]), // not normalized
        Some(vec![band(Some("a"), None, 0)]),
        Some(vec![band(None, None, 2)]), // ahead of durable coverage
        Some(vec![band(None, None, 1)]), // claims Run row already moved
    ];
    for bands in cases {
        let mut bad = old.clone();
        bad.format_version = 5;
        bad.range_watermarks = bands;
        fs::write(
            storage.directory.join("MANIFEST.json"),
            serde_json::to_vec(&bad).unwrap(),
        )
        .unwrap();
        assert!(LocalStorage::open(dir.path()).is_err());
        assert!(storage.backup_view().is_err());
    }
    for version in [4, 6] {
        let mut bad = old.clone();
        bad.format_version = version;
        bad.range_watermarks = Some(vec![band(None, None, 0)]);
        fs::write(
            storage.directory.join("MANIFEST.json"),
            serde_json::to_vec(&bad).unwrap(),
        )
        .unwrap();
        assert!(LocalStorage::open(dir.path()).is_err());
    }
    let mut wire = serde_json::to_value(&old).unwrap();
    wire["format_version"] = serde_json::json!(5);
    wire["range_watermarks"] =
        serde_json::json!([{"start":null,"end":null,"watermark":0,"unknown":1}]);
    fs::write(
        storage.directory.join("MANIFEST.json"),
        serde_json::to_vec(&wire).unwrap(),
    )
    .unwrap();
    assert!(LocalStorage::open(dir.path()).is_err());
}

#[test]
fn reused_run_proof_includes_closed_maximum_and_base_proof_checks_each_partition() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    for (seq, id) in [(1, "a"), (2, "z")] {
        publish(
            &storage,
            seq,
            &ResourceId::parse(id).unwrap(),
            "type",
            MutationOperation::Put,
            &[seq as u8],
        );
    }
    storage.flush_delta().unwrap();
    let old = storage.read_state().unwrap().file_view.clone();
    let mut bad = old.manifest.clone();
    bad.format_version = 5;
    bad.range_watermarks = Some(vec![band(None, Some("z"), 0), band(Some("z"), None, 2)]);
    // Only the INCLUSIVE maximum z changed. Reusing [a,z) would miss it.
    assert_eq!(
        FileReadView::with_previous(
            bad,
            old.bases.clone(),
            old.runs.clone(),
            &storage.config,
            Some(&old)
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );
    storage
        .checkpoint_range(
            &CheckpointRange {
                start: None,
                end: None,
            },
            CommitSeq(2),
        )
        .unwrap();
    let good = storage.read_state().unwrap().file_view.clone();
    let mut bad = good.manifest.clone();
    bad.range_watermarks = Some(vec![band(None, Some("z"), 2), band(Some("z"), None, 1)]);
    assert_eq!(
        FileReadView::with_previous(
            bad.clone(),
            good.bases.clone(),
            good.runs.clone(),
            &storage.config,
            Some(&good)
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );
    fs::write(
        storage.directory.join("MANIFEST.json"),
        serde_json::to_vec(&bad).unwrap(),
    )
    .unwrap();
    assert!(LocalStorage::open(dir.path()).is_err());
    assert!(storage.backup_view().is_err());
}

#[test]
fn local_v5_can_reuse_a_legacy_json_base_at_its_original_header_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base");
    fs::create_dir(&base).unwrap();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "magic":"COGNIVIUM-BASE-1", "commit_seq":1,
        "versions":{"a":[{"commit_seq":1,"type_url":"type","schema_version":1,"operation":"put","payload":[1]}]}
    })).unwrap();
    let name = "CHECKPOINT-000001.segment";
    fs::write(base.join(name), &bytes).unwrap();
    let original = serde_json::json!({"format_version":1,"generation":1,"commit_seq":1,"segment":name,"bytes":bytes.len(),
        "digest":cognivium_common::Digest::blake3(&bytes),"crc32":cognivium_common::checksum::hash(&bytes),"row_count":0});
    fs::write(
        base.join("MANIFEST.json"),
        serde_json::to_vec(&original).unwrap(),
    )
    .unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    publish(
        &storage,
        2,
        &ResourceId::parse("z").unwrap(),
        "type",
        MutationOperation::Put,
        &[2],
    );
    let receipt = storage
        .checkpoint_range(
            &CheckpointRange {
                start: Some(ResourceId::parse("z").unwrap()),
                end: None,
            },
            CommitSeq(2),
        )
        .unwrap();
    assert_eq!(receipt.stats.reused_bases, 1);
    assert_eq!(fs::read(base.join(name)).unwrap(), bytes);
    assert!(storage.backup_view().is_ok());
    drop(storage);
    let reopened = LocalStorage::open(dir.path()).unwrap();
    for (seq, id) in [(1, "a"), (2, "z")] {
        assert_eq!(
            reopened
                .snapshot(CommitSeq(2))
                .unwrap()
                .get(&ResourceId::parse(id).unwrap())
                .unwrap(),
            Some(vec![seq])
        );
    }
}
