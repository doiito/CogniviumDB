use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use cognivium_private_file::read_private_bytes;
use cognivium_strict_json::parse_strict_json;
use serde_json::{Map, Value};

use super::model::Arm;
use crate::{LiveError, LiveResult};

const MAXIMUM_SCENARIO_BYTES: u64 = 16 * 1024;

#[derive(Debug)]
pub(crate) struct Scenario {
    pub(crate) arm: Arm,
    pub(crate) base_url: String,
    pub(crate) bearer_token: String,
    pub(crate) server_ca_file: PathBuf,
    pub(crate) client_certificate_file: PathBuf,
    pub(crate) client_private_key_file: PathBuf,
    pub(crate) server_name: String,
    pub(crate) daemon_pid: u32,
    pub(crate) fixture_digest: String,
}

impl Scenario {
    pub(crate) fn read(path: &Path) -> LiveResult<Self> {
        require_private_mode(path)?;
        let snapshot = read_private_bytes(
            path,
            "gRPC performance live scenario",
            MAXIMUM_SCENARIO_BYTES,
        )
        .map_err(|_| LiveError::new("scenario-file"))?;
        require_private_mode(path)?;
        let value = parse_strict_json(&snapshot.bytes, MAXIMUM_SCENARIO_BYTES as usize, 8, 64)
            .map_err(|_| LiveError::new("scenario-json"))?;
        let object = value
            .as_object()
            .ok_or_else(|| LiveError::new("scenario-shape"))?;
        let expected = [
            "arm",
            "base_url",
            "bearer_token",
            "client_certificate_file",
            "client_private_key_file",
            "daemon_pid",
            "fixture_digest",
            "server_ca_file",
            "server_name",
        ]
        .into_iter()
        .collect::<BTreeSet<_>>();
        if object.keys().map(String::as_str).collect::<BTreeSet<_>>() != expected {
            return Err(LiveError::new("scenario-fields"));
        }
        let arm = Arm::parse(required_string(object, "arm", 8)?)
            .ok_or_else(|| LiveError::new("scenario-arm"))?;
        let daemon_pid = object
            .get("daemon_pid")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .filter(|value| *value > 1)
            .ok_or_else(|| LiveError::new("scenario-pid"))?;
        let fixture_digest = required_string(object, "fixture_digest", 64)?.to_owned();
        if fixture_digest.len() != 64
            || !fixture_digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            || fixture_digest.bytes().any(|byte| byte.is_ascii_uppercase())
        {
            return Err(LiveError::new("scenario-digest"));
        }
        Ok(Self {
            arm,
            base_url: required_string(object, "base_url", 2048)?.to_owned(),
            bearer_token: required_string(object, "bearer_token", 16 * 1024)?.to_owned(),
            server_ca_file: required_path(object, "server_ca_file")?,
            client_certificate_file: required_path(object, "client_certificate_file")?,
            client_private_key_file: required_path(object, "client_private_key_file")?,
            server_name: required_string(object, "server_name", 253)?.to_owned(),
            daemon_pid,
            fixture_digest,
        })
    }
}

fn required_string<'a>(
    object: &'a Map<String, Value>,
    name: &str,
    maximum_bytes: usize,
) -> LiveResult<&'a str> {
    object
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= maximum_bytes && !value.contains('\0'))
        .ok_or_else(|| LiveError::new("scenario-value"))
}

fn required_path(object: &Map<String, Value>, name: &str) -> LiveResult<PathBuf> {
    let path = PathBuf::from(required_string(object, name, 4096)?);
    if !path.is_absolute() {
        return Err(LiveError::new("scenario-path"));
    }
    Ok(path)
}

#[cfg(unix)]
fn require_private_mode(path: &Path) -> LiveResult<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let metadata = std::fs::symlink_metadata(path).map_err(|_| LiveError::new("scenario-file"))?;
    if !metadata.file_type().is_file()
        || metadata.file_type().is_symlink()
        || metadata.nlink() != 1
        || metadata.permissions().mode() & 0o777 != 0o600
    {
        return Err(LiveError::new("scenario-mode"));
    }
    Ok(())
}

#[cfg(not(unix))]
fn require_private_mode(_: &Path) -> LiveResult<()> {
    Err(LiveError::new("scenario-platform"))
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn scenario_requires_exact_shape_and_private_regular_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("scenario.json");
        std::fs::write(
            &path,
            br#"{
                "arm":"grpc",
                "base_url":"https://127.0.0.1:9443",
                "bearer_token":"secret",
                "client_certificate_file":"/private/client.crt",
                "client_private_key_file":"/private/client.key",
                "daemon_pid":42,
                "fixture_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "server_ca_file":"/private/ca.crt",
                "server_name":"localhost"
            }"#,
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let scenario = Scenario::read(&path).unwrap();
        assert_eq!(scenario.arm, Arm::Grpc);
        assert_eq!(scenario.daemon_pid, 42);

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(Scenario::read(&path).is_err());
    }
}
