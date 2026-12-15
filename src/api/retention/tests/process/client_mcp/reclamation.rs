//! Ordinary daemon + actual Rust transport + stdio MCP, including TERM recovery.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;
use cognivium_client::{
    RetentionDiscardFailedRequest, RetentionReclaimRequest, RetentionReclamationPlanRequest,
    RetentionTerminalKind, encode_retention_reclamation_continuation,
};

const PLAN: &str = "cognivium_retention_reclamation_plan";
const RECLAIM: &str = "cognivium_retention_reclaim";
const DISCARD: &str = "cognivium_retention_discard_failed";
const TOOLS: &str = "cognivium_retention_reclamation_plan,cognivium_retention_reclaim,cognivium_retention_discard_failed";
const MANAGER: &str = "terminal-sdk-mcp";
fn content(responses: &[Value]) -> &Value {
    assert_eq!(responses.len(), 1);
    assert!(responses[0].get("error").is_none());
    &responses[0]["result"]["structuredContent"]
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
#[ignore = "requires source-bound ordinary daemon and MCP in COGNIVIUM_RETENTION_TERMINAL_* environment"]
async fn actual_sdk_mcp_plan_terminal_exact_receipts_permissions_audit_and_term_replay() {
    let daemon = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_TERMINAL_DAEMON").expect("source-bound daemon"),
    );
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_TERMINAL_MCP").expect("source-bound MCP"),
    );
    assert!(daemon.is_absolute() && daemon.is_file() && program.is_absolute() && program.is_file());
    let (root, db) = physical::ready(3, true);
    physical::activate(&db, 1, None);
    physical::activate(&db, 2, Some(1));
    for generation in [3, 4] {
        if generation == 4 {
            physical::register(&db, 4);
        }
        db.fail_retention_generation(
            "system",
            generation,
            &format!("client-prepare-fail-{generation}"),
            &crate::RetentionFailRequest {
                failure_code: "SDK_MCP_TERMINAL_TEST".into(),
                deadline_ms: 30000,
            },
            &physical::manage(),
            cognivium_common::Deadline::unbounded(),
        )
        .unwrap();
    }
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
        "{},{MANAGER}=system|subject=terminal-client-subject|allow=retention.manage,terminal-tenant=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 141, &keys);
    first.ready(&http, &base).await;
    let sdk = client(&base, MANAGER);
    let initial_audit = audit(&http, &base).await;
    let request = RetentionReclamationPlanRequest {
        limit: 1,
        ..Default::default()
    };
    let page = sdk.plan_retention_reclamation(&request).await.unwrap();
    assert_eq!(page.rows[0].generation, 1);
    assert_eq!(page.observed_head, head);
    let token = encode_retention_reclamation_continuation(&page.continuation.unwrap()).unwrap();
    let next = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[call(
            1,
            PLAN,
            json!({"request":{"operation":"reclaim_retired","continuation":token}}),
        )],
        140,
    )
    .await;
    assert_eq!(content(&next)["observed_head"], head.to_string());
    assert_eq!(content(&next)["rows"][0]["generation"], "2");
    for credential in ["read-key", "terminal-tenant"] {
        assert_eq!(
            client(&base, credential)
                .plan_retention_reclamation(&request)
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
            credential,
            Some(TOOLS),
            &[call(
                1,
                PLAN,
                json!({"request":{"operation":"reclaim_retired"}}),
            )],
            if credential == "read-key" { 141 } else { 142 },
        )
        .await;
        assert_eq!(content(&denied)["error"]["code"], "FORBIDDEN");
    }
    let disabled = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        None,
        &[call(1, RECLAIM, json!({}))],
        143,
    )
    .await;
    assert_eq!(disabled[0]["error"]["code"], -32602);
    let mut raw=serde_json::to_string(&call(1,RECLAIM,json!({"idempotency_key":"never-executed","request":{"generations":["1"],"expected_catalog_revision":page.revision.to_string()}}))).unwrap();
    raw = raw.replace(
        "\"generations\":[\"1\"]",
        "\"generations\":[\"1\"],\"gener\\u0061tions\":[\"1\"]",
    );
    assert!(raw.contains("gener\\u0061tions"));
    let (_, responses) = mcp_frames(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[raw.into_bytes()],
        144,
    )
    .await;
    assert!(responses.is_empty());
    assert_eq!(audit(&http, &base).await, initial_audit);
    let reclaim = RetentionReclaimRequest {
        generations: vec![1],
        expected_catalog_revision: page.revision,
        minimum_retired_commits: 1,
        limits: Default::default(),
    };
    let reclaimed = sdk
        .reclaim_retention_generations("sdk-original-reclaim", &reclaim)
        .await
        .unwrap();
    assert_eq!(reclaimed.receipt.commit_seq, head + 1);
    assert_eq!(reclaimed.physical_progress.unwrap().quarantined, 1);
    let reclaim_args = json!({"idempotency_key":"sdk-original-reclaim","request":{"generations":["1"],"expected_catalog_revision":reclaim.expected_catalog_revision.to_string()}});
    let replay = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[call(1, RECLAIM, reclaim_args.clone())],
        145,
    )
    .await;
    assert_eq!(
        content(&replay)["receipt"]["commit_seq"],
        (head + 1).to_string()
    );
    assert_eq!(content(&replay)["receipt"]["idempotent_replay"], true);
    assert!(content(&replay)["physical_progress"].is_null());
    let failed = sdk
        .plan_retention_reclamation(&RetentionReclamationPlanRequest {
            operation: RetentionTerminalKind::DiscardFailed,
            ..Default::default()
        })
        .await
        .unwrap();
    let discard = RetentionDiscardFailedRequest {
        generations: vec![3, 4],
        expected_catalog_revision: failed.revision,
        limits: Default::default(),
    };
    let discard_args = json!({"idempotency_key":"mcp-original-discard","request":{"generations":["3","4"],"expected_catalog_revision":failed.revision.to_string()}});
    let fresh = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[call(1, DISCARD, discard_args.clone())],
        146,
    )
    .await;
    assert_eq!(
        content(&fresh)["receipt"]["commit_seq"],
        (head + 2).to_string()
    );
    assert_eq!(content(&fresh)["physical_progress"]["quarantined"], "1");
    assert_eq!(
        content(&fresh)["physical_progress"]["physical_pending"],
        "0"
    );
    let discarded = sdk
        .discard_failed_retention_generations("mcp-original-discard", &discard)
        .await
        .unwrap();
    assert!(discarded.receipt.idempotent_replay && discarded.physical_progress.is_none());
    let restart = sdk.plan_retention_reclamation(&request).await.unwrap();
    let restart_token =
        encode_retention_reclamation_continuation(&restart.continuation.unwrap()).unwrap();
    let after_audit = audit(&http, &base).await;
    for seq in [head + 1, head + 2] {
        let events: Vec<_> = after_audit
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["commit_seq"] == seq)
            .collect();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["subject"], "terminal-client-subject");
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 142, &keys);
    second.ready(&http, &base).await;
    let stale = sdk
        .plan_retention_reclamation(&RetentionReclamationPlanRequest {
            continuation: Some(restart_token.clone()),
            ..request.clone()
        })
        .await
        .unwrap_err();
    assert_eq!(stale.server().unwrap().status, 409);
    let stale = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[call(
            1,
            PLAN,
            json!({"request":{"operation":"reclaim_retired","continuation":restart_token}}),
        )],
        147,
    )
    .await;
    assert_eq!(content(&stale)["error"]["code"], "RETENTION_CATALOG_CURSOR");
    let replay = sdk
        .reclaim_retention_generations("sdk-original-reclaim", &reclaim)
        .await
        .unwrap();
    let mut expected = reclaimed.receipt;
    expected.idempotent_replay = true;
    assert_eq!(replay.receipt, expected);
    assert!(replay.physical_progress.is_none());
    assert_eq!(
        sdk.discard_failed_retention_generations("mcp-original-discard", &discard)
            .await
            .unwrap(),
        discarded
    );
    let replays = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[
            call(1, RECLAIM, reclaim_args.clone()),
            call(2, DISCARD, discard_args.clone()),
        ],
        148,
    )
    .await;
    let mut successful = 0;
    for (i, seq) in [head + 1, head + 2].into_iter().enumerate() {
        let value = &replays[i]["result"]["structuredContent"];
        if let Some(error) = value.get("error") {
            assert_eq!(error["code"], "RETENTION_WRITE_BUSY", "{value}");
            assert_eq!(error["retryable"], true);
            assert!(value.get("receipt").is_none());
            assert!(value.get("physical_progress").is_none());
            continue;
        }
        assert_eq!(value["receipt"]["commit_seq"], seq.to_string());
        assert_eq!(value["receipt"]["idempotent_replay"], true);
        assert!(value["physical_progress"].is_null());
        successful += 1;
    }
    assert!(successful >= 1);
    // Explicit caller recovery, not a hidden SDK/MCP retry or a changed key.
    for (index, (name, arguments, original)) in [
        (RECLAIM, reclaim_args, &expected),
        (DISCARD, discard_args, &discarded.receipt),
    ]
    .into_iter()
    .enumerate()
    {
        let confirmed = mcp(
            &program,
            root.path(),
            &base,
            MANAGER,
            Some(TOOLS),
            &[call(1, name, arguments)],
            149 + index as u8,
        )
        .await;
        let value = content(&confirmed);
        assert_eq!(
            value["receipt"]["commit_seq"],
            original.commit_seq.to_string()
        );
        assert_eq!(value["receipt"]["trace_id"], original.trace_id);
        assert_eq!(
            value["receipt"]["operation"],
            serde_json::to_value(original.operation).unwrap()
        );
        assert_eq!(
            value["receipt"]["generations"],
            json!(
                original
                    .generations
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
            )
        );
        assert_eq!(value["receipt"]["state"], "reclaimed");
        assert_eq!(value["receipt"]["idempotent_replay"], true);
        assert!(value["physical_progress"].is_null());
    }
    assert_eq!(audit(&http, &base).await, after_audit);
    // Management permission deliberately does not imply retention.read.
    let health = client(&base, "read-key")
        .retention_health(Default::default())
        .await
        .unwrap();
    assert_eq!(health.catalog_active_generation, Some(2));
    assert_eq!(health.runtime_generation, Some(2));
    assert_eq!(health.runtime_durable_head, Some(head + 2));
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head + 2);
    db.verify().unwrap();
}
