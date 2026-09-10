use super::*;

#[test]
fn wal_streaming_visit_matches_collecting_reader_and_never_repairs_or_hides_failure() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    for seq in 1..=21 {
        wal.append(seq, &[seq as u8; 256]).unwrap();
    }
    let current = wal.current_path();
    drop(wal);
    let expected = inspect(directory.path(), &config()).unwrap();
    let mut count = 0_usize;
    let report = visit(directory.path(), &config(), |frame| {
        let other = &expected.frames[count];
        assert_eq!(
            (
                frame.segment_id,
                frame.offset,
                frame.commit_seq,
                frame.format_version,
                frame.payload.as_slice()
            ),
            (
                other.segment_id,
                other.offset,
                other.commit_seq,
                other.format_version,
                other.payload.as_slice()
            )
        );
        count += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!((count, report.recovered_head), (21, 21));
    assert_eq!(report.valid_current_bytes, expected.valid_current_bytes);
    let before = bytes(directory.path());
    let mut calls = 0;
    let error = visit(directory.path(), &config(), |_| {
        calls += 1;
        Err(cognivium_common::StableError::new("CALLER_FAILED", "stop"))
    })
    .unwrap_err();
    assert_eq!((calls, error.code.as_str()), (1, "CALLER_FAILED"));
    assert_eq!(bytes(directory.path()), before);
    OpenOptions::new()
        .append(true)
        .open(current)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let before = bytes(directory.path());
    let report = visit(directory.path(), &config(), |_| Ok(())).unwrap();
    assert_eq!(
        report.observed_current_bytes - report.valid_current_bytes,
        4
    );
    assert_eq!(bytes(directory.path()), before);
    let sealed = files::segment_path(&directory.path().join("wal"), 1);
    let mut damaged = fs::read(&sealed).unwrap();
    damaged[40] ^= 1;
    fs::write(sealed, damaged).unwrap();
    assert!(visit(directory.path(), &config(), |_| Ok(())).is_err());
}
