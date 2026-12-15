use super::*;
use serde_json::json;

const REGISTER_TOOL: &str = "cognivium_retention_register";
const BUILD_TOOL: &str = "cognivium_retention_build";
const TOOLS: &str = "cognivium_retention_register,cognivium_retention_build";

struct Peer<'a> {
    manifest: &'a Value,
    evidence: &'a Path,
    base: &'a str,
}
impl Peer<'_> {
    async fn call(
        &self,
        token: &str,
        enabled: bool,
        tool: &str,
        arguments: Value,
        label: &str,
    ) -> Value {
        let (manifest, evidence, base) = (self.manifest, self.evidence, self.base);
        let frame = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":tool,"arguments":arguments,"_meta":{
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{},
            "io.modelcontextprotocol/clientInfo":{"name":"encrypted-retention-live","version":"1"}
        }}});
        let input = evidence.join(format!("mcp-{label}.jsonl"));
        let mut bytes = serde_json::to_vec(&frame).unwrap();
        bytes.push(b'\n');
        std::fs::write(&input, bytes).unwrap();
        let mut cmd = tokio::process::Command::new(manifest["mcp"].as_str().unwrap());
        cmd.args(["--base-url", base, "--allow-insecure-loopback"])
            .env("COGNIVIUM_API_TOKEN", token)
            .stdin(std::fs::File::open(input).unwrap());
        if enabled {
            cmd.args(["--tools", TOOLS]);
        }
        command(cmd, evidence, &format!("mcp-{label}")).await;
        let output = std::fs::read_to_string(evidence.join(format!("mcp-{label}.stdout"))).unwrap();
        let responses: Vec<Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(responses.len(), 1);
        responses.into_iter().next().unwrap()
    }
}
fn content(response: &Value) -> Value {
    assert!(response.get("error").is_none(), "{response}");
    response["result"]["structuredContent"].clone()
}

pub(super) async fn exercise(
    manifest: &Value,
    evidence: &Path,
    base: &str,
    before: bool,
    original: Option<Value>,
) -> Value {
    let peer = Peer {
        manifest,
        evidence,
        base,
    };
    let register = json!({"idempotency_key":"encrypted-mcp-register","request":{
        "provider":"retention.paged","options_json":"{\"version\":1}","deadline_ms":30000}});
    if before {
        let disabled = peer
            .call(
                "retention-admin",
                false,
                REGISTER_TOOL,
                register.clone(),
                "disabled",
            )
            .await;
        assert_eq!(disabled["error"]["code"], -32602);
        for (i, token) in ["read-only-key", "tenant-admin"].into_iter().enumerate() {
            let denied = peer
                .call(
                    token,
                    true,
                    REGISTER_TOOL,
                    register.clone(),
                    &format!("denied-{i}"),
                )
                .await;
            assert_eq!(content(&denied)["error"]["code"], "FORBIDDEN");
        }
    }
    let phase = if before { "before" } else { "after" };
    let registered = content(
        &peer
            .call(
                "retention-admin",
                true,
                REGISTER_TOOL,
                register,
                &format!("register-{phase}"),
            )
            .await,
    );
    assert!(
        registered["generation"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let build = json!({"generation":registered["generation"],"idempotency_key":"encrypted-mcp-build","request":{"deadline_ms":30000}});
    if before {
        let mut short = build.clone();
        short["request"]["maximum_metadata_operations"] = "1".into();
        let failure = content(
            &peer
                .call(
                    "retention-admin",
                    true,
                    BUILD_TOOL,
                    short,
                    "physical-progress",
                )
                .await,
        );
        assert_eq!(failure["error"]["code"], "IO_OPERATION_LIMIT");
        assert_eq!(failure["progress_status"], "observed");
        assert_eq!(
            failure["retention_build_progress"]["io"]["metadata_operations"],
            "1"
        );
    }
    let ready = content(
        &peer
            .call(
                "retention-admin",
                true,
                BUILD_TOOL,
                build,
                &format!("build-{phase}"),
            )
            .await,
    );
    assert_eq!(ready["state"], "ready");
    let actual = json!([registered, ready]);
    if let Some(mut expected) = original {
        for item in expected.as_array_mut().unwrap() {
            item["idempotent_replay"] = true.into();
        }
        assert_eq!(actual, expected);
    } else {
        std::fs::write(
            evidence.join("mcp.receipts"),
            serde_json::to_vec_pretty(&actual).unwrap(),
        )
        .unwrap();
    }
    actual
}
