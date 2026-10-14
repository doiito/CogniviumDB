pub(crate) mod http;
pub(crate) mod process;
pub(crate) mod state;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use cognivium_client::{Client, ClientConfig};
use cognivium_credentials::BearerCredential;
use serde::Serialize;
use serde_json::{Value, json};

use self::process::{Programs, RunnerOutput, run_bounded};

pub(crate) const SCENARIO_ENVIRONMENT: &str = "COGNIVIUM_SIGNED_SDK_SCENARIO";

pub(crate) struct PersistentFixture {
    _temporary: tempfile::TempDir,
    root: PathBuf,
}

impl std::fmt::Debug for PersistentFixture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PersistentFixture")
            .field("root", &"[REDACTED]")
            .finish()
    }
}

impl PersistentFixture {
    pub(crate) fn new() -> Self {
        fs::create_dir_all("target/signed-sdk-governance-e2e")
            .expect("create persistent E2E parent");
        let temporary = tempfile::Builder::new()
            .prefix("run.")
            .tempdir_in("target/signed-sdk-governance-e2e")
            .expect("create persistent E2E directory");
        let root = temporary.path().canonicalize().expect("canonical E2E root");
        Self {
            _temporary: temporary,
            root,
        }
    }

    pub(crate) fn data_dir(&self) -> PathBuf {
        self.root.join("data")
    }

    pub(crate) fn path(&self, name: &str) -> PathBuf {
        assert!(!name.is_empty() && !name.contains('/'));
        self.root.join(name)
    }

    pub(crate) fn publish_json<T: Serialize>(&self, name: &str, value: &T) -> PathBuf {
        let bytes = serde_json::to_vec(value).expect("serialize private JSON");
        assert!(
            bytes.len() <= 64 * 1024,
            "private JSON exceeds its boundary"
        );
        let target = self.path(name);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&target)
            .expect("create private JSON");
        file.write_all(&bytes).expect("write private JSON");
        file.sync_all().expect("sync private JSON");
        drop(file);
        assert_eq!(
            fs::metadata(&target)
                .expect("private JSON metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        target
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    Rust,
    Go,
    Java,
    PythonSync,
    PythonAsync,
    TypeScript,
}

impl Lane {
    pub(crate) const ALL: [Self; 6] = [
        Self::Rust,
        Self::Go,
        Self::Java,
        Self::PythonSync,
        Self::PythonAsync,
        Self::TypeScript,
    ];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Rust => "rust",
            Self::Go => "go",
            Self::Java => "java",
            Self::PythonSync => "python-sync",
            Self::PythonAsync => "python-async",
            Self::TypeScript => "typescript",
        }
    }
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scenario<'a> {
    pub(crate) format: &'static str,
    pub(crate) base_url: &'a str,
    pub(crate) deletion_id: &'a str,
    pub(crate) initial_revision: u64,
    pub(crate) initial_revision_commit_seq: u64,
    pub(crate) source: &'a str,
    pub(crate) reason: &'a str,
    pub(crate) initiator_bearer_token: &'a str,
    pub(crate) approval_bearer_token: &'a str,
    pub(crate) reader_bearer_token: &'a str,
}

impl std::fmt::Debug for Scenario<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Scenario")
            .field("format", &self.format)
            .field("base_url", &self.base_url)
            .field("deletion_id", &self.deletion_id)
            .field("initial_revision", &self.initial_revision)
            .field(
                "initial_revision_commit_seq",
                &self.initial_revision_commit_seq,
            )
            .field("source", &self.source)
            .field("reason", &"[REDACTED]")
            .field("initiator_bearer_token", &"[REDACTED]")
            .field("approval_bearer_token", &"[REDACTED]")
            .field("reader_bearer_token", &"[REDACTED]")
            .finish()
    }
}

pub(crate) async fn run_rust(scenario: &Scenario<'_>) {
    let client = Client::new(
        ClientConfig::builder(scenario.base_url, scenario.initiator_bearer_token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(10))
            .build()
            .expect("Rust SDK config"),
    )
    .expect("Rust SDK client");
    let establish = json!({
        "source": scenario.source,
        "reason": scenario.reason,
        "expected_revision": scenario.initial_revision,
        "expected_revision_commit_seq": scenario.initial_revision_commit_seq
    });
    let first: Value = client
        .establish_deletion_hold(
            scenario.deletion_id,
            scenario.approval_bearer_token,
            &establish,
        )
        .await
        .expect("Rust SDK establish hold");
    let establish_commit = assert_receipt(&first, scenario.initial_revision + 1, false);
    assert!(establish_commit > scenario.initial_revision_commit_seq);
    let replay: Value = client
        .establish_deletion_hold(
            scenario.deletion_id,
            scenario.approval_bearer_token,
            &establish,
        )
        .await
        .expect("Rust SDK replay establish hold");
    assert_eq!(receipt_identity(&first), receipt_identity(&replay));
    assert_eq!(
        assert_receipt(&replay, scenario.initial_revision + 1, true),
        establish_commit
    );
    let release = json!({
        "expected_revision": scenario.initial_revision + 1,
        "expected_revision_commit_seq": establish_commit
    });
    let released: Value = client
        .release_deletion_hold(
            scenario.deletion_id,
            scenario.approval_bearer_token,
            &release,
        )
        .await
        .expect("Rust SDK release hold");
    let release_commit = assert_receipt(&released, scenario.initial_revision + 2, false);
    assert_eq!(release_commit, establish_commit + 1);
    let release_replay: Value = client
        .release_deletion_hold(
            scenario.deletion_id,
            scenario.approval_bearer_token,
            &release,
        )
        .await
        .expect("Rust SDK replay release hold");
    assert_eq!(
        receipt_identity(&released),
        receipt_identity(&release_replay)
    );
    assert_eq!(
        assert_receipt(&release_replay, scenario.initial_revision + 2, true),
        release_commit
    );
    let reader = Client::new(
        ClientConfig::builder(scenario.base_url, scenario.reader_bearer_token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(10))
            .build()
            .expect("Rust SDK reader config"),
    )
    .expect("Rust SDK reader client");
    let record: Value = reader
        .get_deletion_record(scenario.deletion_id)
        .await
        .expect("Rust SDK final deletion record");
    assert_eq!(record["revision"], scenario.initial_revision + 2);
    assert_eq!(record["revision_commit_seq"], release_commit);
    assert_eq!(record["hold"], Value::Null);
}

pub(crate) fn run_external(programs: &Programs, lane: Lane, scenario_path: &Path) -> RunnerOutput {
    assert_ne!(lane, Lane::Rust);
    let mut command = match lane {
        Lane::Go => {
            let mut command = Command::new("go");
            command
                .current_dir(programs.repository.join("sdk/go"))
                .args([
                    "test",
                    "./cogniviumdb",
                    "-run",
                    "^TestSignedGovernanceLive$",
                    "-count=1",
                ]);
            command
        }
        Lane::Java => {
            let mut command = Command::new("java");
            command.current_dir(&programs.repository).args([
                "-cp",
                "target/client-sdk/java",
                "io.cogniviumdb.SignedGovernanceE2eTest",
            ]);
            command
        }
        Lane::PythonSync | Lane::PythonAsync => {
            let expression = if lane == Lane::PythonSync {
                "signed_governance_sync"
            } else {
                "signed_governance_async"
            };
            let mut command = Command::new("python3");
            command
                .current_dir(programs.repository.join("sdk/python"))
                .env("PYTHONPATH", "src")
                .args([
                    "-m",
                    "pytest",
                    "-q",
                    "tests/test_signed_governance_live.py",
                    "-k",
                    expression,
                ]);
            command
        }
        Lane::TypeScript => {
            let mut command = Command::new("node");
            command
                .current_dir(programs.repository.join("sdk/typescript"))
                .args(["--test", "dist-tests/tests/signed-governance-live.test.js"]);
            command
        }
        Lane::Rust => unreachable!("Rust runs in-process"),
    };
    command.env(SCENARIO_ENVIRONMENT, scenario_path);
    run_bounded(command)
}

pub(crate) fn assert_no_secret(haystack: &str, secrets: &[&str]) {
    for secret in secrets {
        assert!(!secret.is_empty());
        assert!(
            !haystack.contains(secret),
            "public process material contained a private test value"
        );
    }
}

fn assert_receipt(value: &Value, version: u64, replay: bool) -> u64 {
    assert_eq!(value["version"], version);
    assert_eq!(value["idempotent_replay"], replay);
    let commit = value["commit_seq"]
        .as_u64()
        .expect("receipt commit sequence");
    assert!(commit > 0);
    commit
}

fn receipt_identity(value: &Value) -> (&Value, &Value, &Value) {
    (&value["id"], &value["version"], &value["commit_seq"])
}

pub(crate) fn credential_secrets<'a>(
    bootstrap: &'a [&'a BearerCredential],
    governance: &'a [(BearerCredential, BearerCredential, BearerCredential)],
) -> Vec<&'a str> {
    let mut secrets = bootstrap
        .iter()
        .map(|value| value.expose())
        .collect::<Vec<_>>();
    for (initiator, approver, reader) in governance {
        secrets.push(initiator.expose());
        secrets.push(approver.expose());
        secrets.push(reader.expose());
    }
    secrets
}
