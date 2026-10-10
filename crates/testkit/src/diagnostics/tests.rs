use super::*;

const TRACE: &str = "0199c006-23c2-7000-a001-0123456789ab";

#[test]
fn envelope_only_emits_validated_fields_and_never_secret_content() {
    let body = format!(
        r#"{{"code":"DEADLINE_EXCEEDED","retryable":false,"trace_id":"{TRACE}","message":"Bearer SECRET","details":{{"key":"SECRET"}}}}"#
    );
    let summary = summarize_error(body.as_bytes());
    assert_eq!(
        summary,
        ErrorSummary::Envelope {
            code: "DEADLINE_EXCEEDED".into(),
            retryable: false,
            trace_id: TRACE.into(),
        }
    );
    assert!(!format!("{summary:?}").contains("SECRET"));
}

#[test]
fn malformed_oversize_missing_duplicate_and_unsafe_fields_are_not_echoed() {
    let valid = format!(r#"{{"code":"CONFLICT","retryable":true,"trace_id":"{TRACE}"}}"#);
    for value in [
        "SECRET".into(),
        "{}".into(),
        valid.replace("CONFLICT", "SECRET\n"),
        valid.replace("CONFLICT", &"A".repeat(65)),
        valid.replace("CONFLICT", "path/SECRET"),
        valid.replace(TRACE, "SECRET"),
        valid.replace("true", "\"SECRET\""),
        valid.replace("\"code\":", "\"code\":\"SECRET\",\"code\":"),
        valid.replace("\"retryable\":", "\"retryable\":false,\"retryable\":"),
        valid.replace("\"trace_id\":", "\"trace_id\":\"SECRET\",\"trace_id\":"),
        format!("{valid} SECRET"),
    ] {
        assert_eq!(summarize_error(value.as_bytes()), ErrorSummary::Invalid);
    }
    assert_eq!(
        summarize_error(&vec![b'x'; ERROR_BODY_LIMIT + 1]),
        ErrorSummary::Oversize
    );
}

#[test]
fn log_tail_is_bounded_private_and_never_overwrites_an_existing_evidence_file() {
    let root = tempfile::tempdir().unwrap();
    let mut log = tempfile::tempfile().unwrap();
    let content = [vec![b'a'; 17], vec![b'z'; LOG_TAIL_LIMIT as usize]].concat();
    log.write_all(&content).unwrap();
    let first = save_log_tail(&log, root.path()).unwrap();
    let second = save_log_tail(&log, root.path()).unwrap();
    assert_ne!(first.path, second.path);
    assert_eq!(first.bytes, LOG_TAIL_LIMIT);
    assert!(first.truncated);
    assert_eq!(std::fs::read(&first.path).unwrap(), content[17..]);
    assert_eq!(std::fs::read(&second.path).unwrap(), content[17..]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(first.path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn empty_small_logs_invalid_source_and_output_errors_leave_no_partial_file() {
    let root = tempfile::tempdir().unwrap();
    let mut log = tempfile::tempfile().unwrap();
    let saved = save_log_tail(&log, root.path()).unwrap();
    assert_eq!(saved.bytes, 0);
    assert!(!saved.truncated);
    log.write_all(b"short").unwrap();
    let saved = save_log_tail(&log, root.path()).unwrap();
    assert_eq!(saved.bytes, 5);
    assert!(!saved.truncated);
    assert_eq!(std::fs::read(saved.path).unwrap(), b"short");
    assert!(save_log_tail(&log, &root.path().join("missing")).is_err());
    #[cfg(unix)]
    {
        let directory = File::open(root.path()).unwrap();
        assert!(save_log_tail(&directory, root.path()).is_err());
    }
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 2);
}

#[cfg(unix)]
#[test]
fn replaced_log_path_cannot_redirect_original_file_handle_capture() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("daemon.log");
    let mut log = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    log.write_all(b"original").unwrap();
    let original = root.path().join("original.log");
    std::fs::rename(&path, &original).unwrap();
    let other = root.path().join("other.log");
    std::fs::write(&other, b"do not read replacement").unwrap();
    symlink(&other, path).unwrap();
    let saved = save_log_tail(&log, root.path()).unwrap();
    assert_eq!(std::fs::read(saved.path).unwrap(), b"original");
}
