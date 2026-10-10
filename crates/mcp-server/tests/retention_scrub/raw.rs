use super::*;
use cognivium_mcp::StrictJsonLineReader;
use rmcp::ServiceExt;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn actual_predecode_rejects_duplicate_target_and_limits_before_any_upstream_io() {
    for arguments in [
        r#"{"generation":"1","generation":"18446744073709551615"}"#,
        r#"{"generation":"1","gener\u0061tion":"18446744073709551615"}"#,
        r#"{"generation":"1","request":{"limits":{"deadline_ms":0,"deadline_ms":30000}}}"#,
        r#"{"generation":"1","request":{"limits":{},"limits":{}}}"#,
    ] {
        let (server, observed) = server(fixture()["response"].clone(), 200, &[SCRUB], 65536);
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
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"name\":\"{SCRUB}\",\"arguments\":{arguments}}}}}\n"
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
