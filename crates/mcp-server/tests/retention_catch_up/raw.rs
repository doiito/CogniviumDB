use super::*;
use cognivium_mcp::StrictJsonLineReader;
use rmcp::ServiceExt;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn raw_duplicate_session_cas_and_refill_are_rejected_before_upstream_transport() {
    for arguments in [
        r#"{"request":{"session":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","session":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","expected_active":null},"idempotency_key":"key"}"#,
        r#"{"request":{"session":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sessio\u006e":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","expected_active":null},"idempotency_key":"key"}"#,
        r#"{"request":{"session":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","expected_active":null,"expected_active":"1"},"idempotency_key":"key"}"#,
        r#"{"request":{"session":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","limits":{},"limits":{},"expected_active":null},"idempotency_key":"key"}"#,
    ] {
        let (server, observed) = server(response(3), 200, &TOOLS, 65536);
        let (server_io, client_io) = tokio::io::duplex(32768);
        let task = tokio::spawn(async move {
            let (read, write) = tokio::io::split(server_io);
            let connection = server.connection_lifetime();
            if let Ok(service) = server
                .serve((
                    StrictJsonLineReader::new(read, 65536, 16, 1024, connection),
                    write,
                ))
                .await
            {
                let _ = service.waiting().await;
            }
        });
        let (read, mut write) = tokio::io::split(client_io);
        let frame = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"name\":\"{}\",\"arguments\":{arguments}}}}}\n",
            TOOLS[3]
        );
        write.write_all(frame.as_bytes()).await.unwrap();
        write.flush().await.unwrap();
        let mut line = String::new();
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(2),
                BufReader::new(read).read_line(&mut line)
            )
            .await
            .unwrap()
            .unwrap(),
            0
        );
        assert!(line.is_empty());
        drop(write);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}
