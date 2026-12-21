use std::collections::BTreeMap;

use serde::Serialize;

use super::data::{BaseSummary, FixtureShape};
use super::filesystem::{FileEntry, inventory, sha256_bytes, shared_relative, write_readonly};
use super::layout::Layout;
use crate::{FixtureError, FixtureResult};

#[derive(Debug, Serialize)]
struct ArmManifest {
    database: String,
    security_source: String,
    security_control_file: String,
}

#[derive(Debug, Serialize)]
struct SharedManifest {
    api_keys_file: String,
    client_secrets_file: String,
    transport_tls_file: String,
}

#[derive(Debug, Serialize)]
struct FixtureManifest {
    schema: &'static str,
    ordinal: u32,
    fixture_digest: String,
    shape: FixtureShape,
    base_head_seq: u64,
    arm_head_seq: u64,
    arms: BTreeMap<&'static str, ArmManifest>,
    shared: SharedManifest,
    directories: Vec<super::filesystem::DirectoryEntry>,
    files: Vec<FileEntry>,
}

#[derive(Debug, Serialize)]
pub(crate) struct FixtureReceipt {
    pub(crate) schema: &'static str,
    pub(crate) ordinal: u32,
    pub(crate) fixture_digest: String,
    pub(crate) manifest_sha256: String,
    pub(crate) resources: usize,
}

pub(crate) fn publish(
    layout: &Layout,
    ordinal: u32,
    shape: FixtureShape,
    base: BaseSummary,
    arm_heads: [u64; 2],
) -> FixtureResult<FixtureReceipt> {
    let manifest_path = layout.root().join("fixture-manifest.json");
    let (directories, files) = inventory(layout.root(), &manifest_path)?;
    if arm_heads[0] != arm_heads[1] || arm_heads[0] <= base.base_head_seq {
        return Err(FixtureError::new("fixture-arm-head"));
    }
    let mut arms = BTreeMap::new();
    for arm in layout.arms() {
        arms.insert(
            arm.name.value(),
            ArmManifest {
                database: relative(layout, &arm.database)?,
                security_source: relative(layout, &arm.source)?,
                security_control_file: relative(layout, &arm.control)?,
            },
        );
    }
    let manifest = FixtureManifest {
        schema: "cognivium.grpc-performance-fixture.v1",
        ordinal,
        fixture_digest: base.fixture_digest.clone(),
        shape,
        base_head_seq: base.base_head_seq,
        arm_head_seq: arm_heads[0],
        arms,
        shared: SharedManifest {
            api_keys_file: path(shared_relative("api-keys.txt"))?,
            client_secrets_file: path(shared_relative("client-secrets.json"))?,
            transport_tls_file: path(shared_relative("transport-tls.json"))?,
        },
        directories,
        files,
    };
    let encoded =
        serde_json::to_vec(&manifest).map_err(|_| FixtureError::new("fixture-manifest"))?;
    let manifest_sha256 = sha256_bytes(&encoded);
    write_readonly(&manifest_path, &encoded)?;
    Ok(FixtureReceipt {
        schema: "cognivium.grpc-performance-fixture-receipt.v1",
        ordinal,
        fixture_digest: base.fixture_digest,
        manifest_sha256,
        resources: shape.resources,
    })
}

fn path(value: std::path::PathBuf) -> FixtureResult<String> {
    value
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| FixtureError::new("fixture-path"))
}

fn relative(layout: &Layout, value: &std::path::Path) -> FixtureResult<String> {
    value
        .strip_prefix(layout.root())
        .ok()
        .and_then(std::path::Path::to_str)
        .filter(|value| !value.is_empty() && !value.starts_with('/'))
        .map(str::to_owned)
        .ok_or_else(|| FixtureError::new("fixture-path"))
}
