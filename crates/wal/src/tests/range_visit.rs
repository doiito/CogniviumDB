use super::*;
use cognivium_common::Digest;

fn populated(path: &Path) -> SegmentedWal {
    let (mut wal, _) =
        SegmentedWal::open_with_config(path, config(), OpenMode::InitializeEmpty).unwrap();
    for sequence in 1..=30 {
        wal.append(sequence, &[sequence as u8; 256]).unwrap();
    }
    wal.sync().unwrap();
    wal
}

#[test]
fn range_visit_filters_delivery_but_returns_a_full_scan_receipt() {
    let directory = tempfile::tempdir().unwrap();
    drop(populated(directory.path()));
    let mut sequences = Vec::new();
    let inspection = visit_range(
        directory.path(),
        &config(),
        WalCommitRange::new(7, 13).unwrap(),
        |frame| {
            sequences.push(frame.commit_seq);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(sequences, (7..=13).collect::<Vec<_>>());
    assert_eq!(inspection.record_count, 7);
    assert_eq!(inspection.wal.recovered_head, 30);
    assert_eq!(inspection.wal.namespace.inventory_scan_passes, 1);
    assert!(inspection.wal.namespace.verified_opens > 0);
}

#[test]
fn invalid_future_and_retained_ranges_fail_with_stable_codes() {
    let directory = tempfile::tempdir().unwrap();
    let mut wal = populated(directory.path());
    assert_eq!(
        WalCommitRange::new(0, 1).unwrap_err().code,
        "WAL_RANGE_INVALID"
    );
    let mut staged = Vec::new();
    let error = visit_range(
        directory.path(),
        &config(),
        WalCommitRange::new(29, 31).unwrap(),
        |frame| {
            staged.push(frame.commit_seq);
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(error.code, "REPLICATION_RANGE_AHEAD");
    assert_eq!(staged, vec![29, 30]);

    wal.advance_retention(WalRetentionAnchor {
        commit_seq: 30,
        provider: "test-pack".into(),
        artifact_path: "recovery/test-pack".into(),
        artifact_format_version: 1,
        artifact_bytes: 1,
        artifact_digest: Digest::blake3(b"pack"),
        first_commit_seq: 1,
        last_commit_seq: 30,
        record_count: 30,
        provider_descriptor: serde_json::json!({}),
    })
    .unwrap();
    for sequence in 31..=35 {
        wal.append(sequence, &[sequence as u8; 32]).unwrap();
    }
    wal.sync().unwrap();
    drop(wal);
    assert_eq!(
        visit_range(
            directory.path(),
            &config(),
            WalCommitRange::new(30, 31).unwrap(),
            |_| Ok(()),
        )
        .unwrap_err()
        .code,
        "REPLICA_RESEED_REQUIRED"
    );
    let mut retained_tail = Vec::new();
    visit_range(
        directory.path(),
        &config(),
        WalCommitRange::new(31, 35).unwrap(),
        |frame| {
            retained_tail.push(frame.commit_seq);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(retained_tail, (31..=35).collect::<Vec<_>>());
}

#[test]
fn visitor_failure_is_preserved_and_never_mutates_wal() {
    let directory = tempfile::tempdir().unwrap();
    drop(populated(directory.path()));
    let before = bytes(directory.path());
    let error = visit_range(
        directory.path(),
        &config(),
        WalCommitRange::new(4, 8).unwrap(),
        |frame| {
            if frame.commit_seq == 6 {
                Err(cognivium_common::StableError::new("EXPORT_LIMIT", "stop"))
            } else {
                Ok(())
            }
        },
    )
    .unwrap_err();
    assert_eq!(error.code, "EXPORT_LIMIT");
    assert_eq!(bytes(directory.path()), before);
}
