pub(crate) mod http;
pub(crate) mod process;
pub(crate) mod state;
pub(crate) mod token;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use cognivium_credentials::BearerCredential;
use cognivium_mcp::approval::{
    ApprovalReference, ApprovalRequestDigest, DELETION_HOLD_ESTABLISH_TOOL,
    DELETION_HOLD_RELEASE_TOOL,
};
use serde_json::{Value, json};

use self::token::unix_seconds;

pub(crate) const PRIVATE_REASON: &str = "signed-e2e-private-legal-reason";

pub(crate) struct PersistentFixture {
    _temporary: tempfile::TempDir,
    root: PathBuf,
}

impl std::fmt::Debug for PersistentFixture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PersistentFixture")
            .field("root", &"redacted")
            .finish()
    }
}

impl PersistentFixture {
    pub(crate) fn new() -> Self {
        fs::create_dir_all("target/mcp-signed-governance-e2e")
            .expect("create persistent E2E parent");
        let temporary = tempfile::Builder::new()
            .prefix("run.")
            .tempdir_in("target/mcp-signed-governance-e2e")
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

    pub(crate) fn publish_json(&self, name: &str, value: &Value) -> PathBuf {
        let bytes = serde_json::to_vec_pretty(value).expect("serialize private JSON");
        self.publish_bytes(name, &bytes)
    }

    pub(crate) fn publish_bytes(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let target = self.path(name);
        let temporary = self.path(&format!(".{name}.next"));
        let _ = fs::remove_file(&temporary);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)
            .expect("create private replacement");
        file.write_all(bytes).expect("write private replacement");
        file.sync_all().expect("sync private replacement");
        drop(file);
        fs::rename(&temporary, &target).expect("publish private replacement");
        OpenOptions::new()
            .read(true)
            .open(&self.root)
            .expect("open E2E directory")
            .sync_all()
            .expect("sync E2E directory");
        target
    }
}

pub(crate) fn write_grant(
    fixture: &PersistentFixture,
    tool: &str,
    deletion_id: &str,
    request: &Value,
    approval_token: &BearerCredential,
) -> (PathBuf, String) {
    assert!(matches!(
        tool,
        DELETION_HOLD_ESTABLISH_TOOL | DELETION_HOLD_RELEASE_TOOL
    ));
    let reference = ApprovalReference::generate().expect("secure approval reference");
    let timestamp = unix_seconds();
    let value = json!({
        "schema": "cognivium.mcp-approval-grants.v1",
        "grants": [{
            "reference": reference.expose(),
            "tool": tool,
            "deletion_id": deletion_id,
            "request_digest": ApprovalRequestDigest::for_value(request)
                .expect("approval request digest")
                .encode(),
            "not_before_unix_seconds": timestamp.saturating_sub(1),
            "expires_at_unix_seconds": timestamp.saturating_add(240),
            "approval_bearer_token": approval_token.expose()
        }]
    });
    let reference = reference.expose().to_owned();
    (
        fixture.publish_json("approval-grants.json", &value),
        reference,
    )
}

pub(crate) fn governance_arguments(deletion_id: &str, request: &Value, reference: &str) -> Value {
    json!({
        "deletion_id": deletion_id,
        "request": request,
        "approval_reference": reference
    })
}

pub(crate) fn assert_no_secret(public: &str, secrets: &[&str]) {
    for secret in secrets {
        assert!(
            !secret.is_empty() && !public.contains(secret),
            "public process output disclosed a private value"
        );
    }
}

pub(crate) fn assert_private_regular(path: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    let metadata = fs::symlink_metadata(path).expect("private source metadata");
    assert!(metadata.file_type().is_file() && !metadata.file_type().is_symlink());
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
}
