//! Actual one-attempt SDK and bounded stdio MCP inspection of real artifacts.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;
use cognivium_client::{RetentionInspectionLimits, RetentionScrubRequest};

const SCRUB: &str = "cognivium_retention_scrub";
const MANAGER: &str = "scrub-client";
fn args() -> Value {
    json!({"generation":"1"})
}
fn content(responses: &[Value]) -> &Value {
    assert_eq!(responses.len(), 1);
    assert!(responses[0].get("error").is_none());
    &responses[0]["result"]["structuredContent"]
}
fn proof(value: &Value) {
    assert!(value.get("error").is_none());
    assert_eq!(value["scope"], "base_artifact");
    assert_eq!(value["full_artifact"], true);
    assert_eq!(value["generation"], "1");
    assert_eq!(value["device_write_bytes"], "0");
    assert!(
        value["device_read_bytes"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    for (field, value) in value.as_object().unwrap() {
        if !["state", "scope", "full_artifact"].contains(&field.as_str()) {
            value.as_str().unwrap().parse::<u64>().unwrap();
        }
    }
}
async fn audit(http: &reqwest::Client, base: &str) -> Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound daemon and MCP in COGNIVIUM_RETENTION_SCRUB_* environment"]
async fn actual_sdk_mcp_fresh_scrub_permissions_limits_tamper_raw_duplicates_and_term_restart() {
    let daemon = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_SCRUB_DAEMON").expect("source-bound daemon"),
    );
    let program =
        PathBuf::from(std::env::var_os("COGNIVIUM_RETENTION_SCRUB_MCP").expect("source-bound MCP"));
    assert!(daemon.is_absolute() && daemon.is_file() && program.is_absolute() && program.is_file());
    let (root, db) = physical::ready(1, true);
    let head = db.metrics().unwrap().commit_seq;
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{},scrub-client=system|subject=rust-mcp-scrub|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 91, &keys);
    first.ready(&http, &base).await;
    let original_audit = audit(&http, &base).await;
    let health = super::super::read(&http, &base, "/v1/retention/health").await;
    let sdk = client(&base, MANAGER);
    let disabled = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        None,
        &[call(1, SCRUB, args())],
        110,
    )
    .await;
    assert_eq!(disabled[0]["error"]["code"], -32602);
    for (index, token) in ["read-key", "tenant-manager"].into_iter().enumerate() {
        assert_eq!(
            client(&base, token)
                .scrub_retention_generation(1, &Default::default())
                .await
                .unwrap_err()
                .server()
                .unwrap()
                .status,
            403
        );
        let denied = mcp(
            &program,
            root.path(),
            &base,
            token,
            Some(SCRUB),
            &[call(1, SCRUB, args())],
            111 + index as u8,
        )
        .await;
        assert_eq!(content(&denied)["error"]["code"], "FORBIDDEN");
    }
    for _ in 0..2 {
        let checked = sdk
            .scrub_retention_generation(1, &Default::default())
            .await
            .unwrap();
        assert!(checked.full_artifact && checked.device_read_bytes > 0);
        assert_eq!(checked.device_write_bytes, 0);
    }
    let request = RetentionScrubRequest {
        limits: RetentionInspectionLimits {
            maximum_metadata_operations: 1,
            ..Default::default()
        },
    };
    assert_eq!(
        sdk.scrub_retention_generation(1, &request)
            .await
            .unwrap_err()
            .server()
            .unwrap()
            .status,
        503
    );
    let limited = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(SCRUB),
        &[call(
            1,
            SCRUB,
            json!({"generation":"1","request":{"limits":{"maximum_metadata_operations":"1"}}}),
        )],
        113,
    )
    .await;
    assert!(content(&limited).get("error").is_some());
    assert!(content(&limited).get("full_artifact").is_none());
    for ordinal in [114, 115] {
        let checked = mcp(
            &program,
            root.path(),
            &base,
            MANAGER,
            Some(SCRUB),
            &[call(1, SCRUB, args())],
            ordinal,
        )
        .await;
        proof(content(&checked));
    }
    for (index, replacement) in [
        r#""generation":"2","generation":"1""#,
        r#""generation":"1","request":{"limits":{"deadline_ms":0,"deadline_ms":30000}}"#,
    ]
    .into_iter()
    .enumerate()
    {
        let encoded = serde_json::to_string(&call(1, SCRUB, args())).unwrap();
        assert_eq!(encoded.matches(r#""generation":"1""#).count(), 1);
        let raw = encoded
            .replace(r#""generation":"1""#, replacement)
            .into_bytes();
        let (_, responses) = mcp_frames(
            &program,
            root.path(),
            &base,
            MANAGER,
            Some(SCRUB),
            &[raw],
            116 + index as u8,
        )
        .await;
        assert!(responses.is_empty());
    }
    let path = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            cognivium_common::Digest::blake3(b"retention").value,
            1
        ))
        .join("schedule.data");
    let original = std::fs::read(&path).unwrap();
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    assert_eq!(
        super::super::read(&http, &base, "/v1/retention/health").await,
        health
    );
    let error = sdk
        .scrub_retention_generation(1, &Default::default())
        .await
        .unwrap_err();
    assert_eq!(error.server().unwrap().status, 500);
    assert!(!error.to_string().contains("schedule.data"));
    let broken = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(SCRUB),
        &[call(1, SCRUB, args())],
        118,
    )
    .await;
    assert!(content(&broken).get("error").is_some());
    assert!(content(&broken).get("full_artifact").is_none());
    assert!(
        !serde_json::to_string(&broken)
            .unwrap()
            .contains("schedule.data")
    );
    std::fs::write(&path, original).unwrap();
    assert!(
        sdk.scrub_retention_generation(1, &Default::default())
            .await
            .unwrap()
            .full_artifact
    );
    proof(content(
        &mcp(
            &program,
            root.path(),
            &base,
            MANAGER,
            Some(SCRUB),
            &[call(1, SCRUB, args())],
            119,
        )
        .await,
    ));
    assert_eq!(audit(&http, &base).await, original_audit);
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 92, &keys);
    second.ready(&http, &base).await;
    assert!(
        sdk.scrub_retention_generation(1, &Default::default())
            .await
            .unwrap()
            .full_artifact
    );
    proof(content(
        &mcp(
            &program,
            root.path(),
            &base,
            MANAGER,
            Some(SCRUB),
            &[call(1, SCRUB, args())],
            120,
        )
        .await,
    ));
    assert_eq!(audit(&http, &base).await, original_audit);
    assert_eq!(
        super::super::read(&http, &base, "/v1/retention/health").await,
        health
    );
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    db.verify().unwrap();
}
