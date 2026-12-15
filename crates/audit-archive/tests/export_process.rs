use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use cognivium_audit_archive::ArchiveStore;
use cognivium_client::{
    QueryAuditEvent, QueryAuditPage, QueryAuditPublication, QueryAuditReadEntry,
    QueryAuditReadPage, QueryAuditRuleStamp,
};

fn first_page() -> QueryAuditReadPage {
    let execution_id = "0123456789abcdef0123456789abcdef";
    QueryAuditReadPage {
        through_seq: 1,
        entries: vec![QueryAuditReadEntry {
            audit: QueryAuditEvent {
                id: format!("query-audit:{execution_id}:0"),
                tenant_id: "tenant-a".into(),
                action: "query_page_prepared".into(),
                subject: "reader".into(),
                object_ids: vec![],
                outcome: "committed".into(),
                timestamp: 100,
                commit_seq: 1,
                hook: None,
            },
            page: QueryAuditPage {
                execution_id: execution_id.into(),
                page_ordinal: 0,
                identity_digest: [1; 32],
                rule_stamp: QueryAuditRuleStamp {
                    generation: 1,
                    digest: [2; 32],
                },
                authorization_digest: [3; 32],
                plan_digest: [4; 32],
                snapshot_seq: 0,
                request_digest: [5; 32],
                publication: QueryAuditPublication::Atomic,
                row_count: 1,
                result_digest: [6; 32],
            },
        }],
        next_after_seq: Some(1),
    }
}

#[test]
fn independent_process_persists_and_resumes_cursor() {
    let temp = tempfile::tempdir().unwrap();
    let token_path = temp.path().join("bearer");
    fs::write(&token_path, "auditor-secret\n").unwrap();
    fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
    let archive_dir = temp.path().join("archive");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let replies = [
            ("after_seq=0", first_page()),
            (
                "after_seq=1",
                QueryAuditReadPage {
                    through_seq: 1,
                    entries: vec![],
                    next_after_seq: None,
                },
            ),
            (
                "after_seq=1",
                QueryAuditReadPage {
                    through_seq: 1,
                    entries: vec![],
                    next_after_seq: None,
                },
            ),
        ];
        let deadline = Instant::now() + Duration::from_secs(20);
        for (expected_cursor, page) in replies {
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "audit export did not connect");
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("audit listener failed: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let count = stream.read(&mut buffer).unwrap();
                assert!(count > 0 && request.len() < 16 * 1024);
                request.extend_from_slice(&buffer[..count]);
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /v1/audit/query-pages?"));
            assert!(request.contains(expected_cursor));
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("authorization: bearer auditor-secret")
            );
            let body = serde_json::to_vec(&page).unwrap();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nx-cognivium-protocol-version: 1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(&body).unwrap();
        }
    });
    for expected_batches in [1, 0] {
        let output = Command::new(env!("CARGO_BIN_EXE_cognivium-audit-export"))
            .args([
                "--base-url",
                &format!("http://{address}"),
                "--bearer-file",
                token_path.to_str().unwrap(),
                "--source",
                "source-a",
                "--tenant",
                "tenant-a",
                "--archive-dir",
                archive_dir.to_str().unwrap(),
                "--max-pages",
                "2",
                "--allow-insecure-loopback",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["batches"], expected_batches);
        assert_eq!(report["last_source_seq"], 1);
    }
    server.join().unwrap();
    let store = ArchiveStore::open(&archive_dir, "source-a", "tenant-a").unwrap();
    assert_eq!(store.last_source_seq(), 1);
    assert_eq!(store.head().archive_seq, 1);
}
