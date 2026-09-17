//! Strict construction of one foreground workload from operator-owned input.

use std::path::Path;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use super::environment::OperationalEnvironmentEvidence;
use super::file_input::{
    bounded_relative_path, canonical_directory, canonical_member_directory, canonical_member_file,
    read_bounded_json,
};
use super::foreground::{
    CheckpointWriteConfig, CheckpointWriteWorkload, ForegroundWorkload, IdleQd1Workload,
    QueryReadWorkload, VerifiedQuery,
};
use super::report::OperationalInterferenceMode;
use crate::engine::{Database, DatabaseAccessMode, DatabaseConfig};
use crate::model::QueryRequest;
use crate::{Error, Result};

const MAX_WORKLOAD_MANIFEST_BYTES: u64 = 8 * 1024 * 1024;
const MAX_QUERY_COUNT: usize = 1024;
const MAX_IDENTITY_BYTES: usize = 256;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkloadManifestWire {
    schema_version: u16,
    gate: String,
    interference_mode: OperationalInterferenceMode,
    database_directory: Option<String>,
    tenant: Option<String>,
    maximum_operations: Option<u64>,
    queries: Option<Vec<Value>>,
    idempotency_prefix: Option<String>,
    payload_bytes: Option<usize>,
}

pub fn load_foreground_workload(
    environment: &OperationalEnvironmentEvidence,
    mode: OperationalInterferenceMode,
    root: Option<&Path>,
    manifest: Option<&Path>,
) -> Result<Box<dyn ForegroundWorkload>> {
    if mode == OperationalInterferenceMode::IdleQd1 {
        if root.is_some() || manifest.is_some() {
            return Err(invalid("idle scenario does not accept a workload manifest"));
        }
        return Ok(Box::<IdleQd1Workload>::default());
    }
    let root = canonical_directory(
        root.ok_or_else(|| invalid("foreground root is required"))?,
        "foreground root",
    )?;
    environment.require_same_mount(&root)?;
    let manifest = canonical_member_file(
        &root,
        manifest.ok_or_else(|| invalid("foreground manifest is required"))?,
        "foreground manifest",
    )?;
    let mut wire: WorkloadManifestWire = read_bounded_json(
        &manifest,
        MAX_WORKLOAD_MANIFEST_BYTES,
        "foreground manifest",
    )?;
    if wire.schema_version != 1
        || wire.gate != "replication_hdd_foreground_input"
        || wire.interference_mode != mode
    {
        return Err(invalid("foreground manifest identity is invalid"));
    }
    match mode {
        OperationalInterferenceMode::ForegroundQueryRead => {
            if wire.idempotency_prefix.is_some() || wire.payload_bytes.is_some() {
                return Err(invalid("query manifest contains checkpoint-only fields"));
            }
            build_query(
                environment,
                &root,
                &wire
                    .database_directory
                    .take()
                    .ok_or_else(|| invalid("query database directory is missing"))?,
                wire.tenant
                    .take()
                    .ok_or_else(|| invalid("query tenant is missing"))?,
                wire.maximum_operations
                    .ok_or_else(|| invalid("query maximum operations is missing"))?,
                wire.queries
                    .take()
                    .ok_or_else(|| invalid("query set is missing"))?,
            )
        }
        OperationalInterferenceMode::CheckpointWrite => {
            if wire.queries.is_some() {
                return Err(invalid("checkpoint manifest contains query-only fields"));
            }
            build_checkpoint(
                environment,
                &root,
                &wire
                    .database_directory
                    .take()
                    .ok_or_else(|| invalid("checkpoint database directory is missing"))?,
                wire.tenant
                    .take()
                    .ok_or_else(|| invalid("checkpoint tenant is missing"))?,
                wire.idempotency_prefix
                    .take()
                    .ok_or_else(|| invalid("checkpoint idempotency prefix is missing"))?,
                wire.payload_bytes
                    .ok_or_else(|| invalid("checkpoint payload bytes are missing"))?,
                wire.maximum_operations
                    .ok_or_else(|| invalid("checkpoint maximum operations is missing"))?,
            )
        }
        OperationalInterferenceMode::IdleQd1 => Err(invalid(
            "idle scenario cannot be constructed from a foreground manifest",
        )),
    }
}

fn build_query(
    environment: &OperationalEnvironmentEvidence,
    root: &Path,
    database_directory: &str,
    tenant: String,
    maximum_operations: u64,
    queries: Vec<Value>,
) -> Result<Box<dyn ForegroundWorkload>> {
    validate_identity(&tenant, "query tenant")?;
    if queries.is_empty() || queries.len() > MAX_QUERY_COUNT {
        return Err(invalid("query set size is outside hard bounds"));
    }
    let database_path = resolve_database_directory(root, database_directory)?;
    environment.require_same_mount(&database_path)?;
    let mut config = DatabaseConfig::new(&database_path);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let database = Arc::new(Database::open(config)?);
    database.verify()?;
    let mut verified = Vec::with_capacity(queries.len());
    for value in queries {
        validate_query_keys(&value)?;
        let request: QueryRequest = serde_json::from_value(value)?;
        verified.push(VerifiedQuery::capture(&database, &tenant, request)?);
    }
    Ok(Box::new(QueryReadWorkload::new(
        database,
        tenant,
        verified,
        maximum_operations,
    )?))
}

#[allow(clippy::too_many_arguments)]
fn build_checkpoint(
    environment: &OperationalEnvironmentEvidence,
    root: &Path,
    database_directory: &str,
    tenant: String,
    idempotency_prefix: String,
    payload_bytes: usize,
    maximum_operations: u64,
) -> Result<Box<dyn ForegroundWorkload>> {
    validate_identity(&tenant, "checkpoint tenant")?;
    validate_identity(&idempotency_prefix, "checkpoint idempotency prefix")?;
    let data_dir = resolve_database_directory(root, database_directory)?;
    environment.require_same_mount(&data_dir)?;
    Ok(Box::new(CheckpointWriteWorkload::new(
        CheckpointWriteConfig {
            data_dir,
            tenant,
            idempotency_prefix,
            payload_bytes,
            maximum_operations,
        },
    )?))
}

fn resolve_database_directory(root: &Path, value: &str) -> Result<std::path::PathBuf> {
    let relative = bounded_relative_path(value, "foreground database directory")?;
    canonical_member_directory(root, &root.join(relative), "foreground database directory")
}

fn validate_identity(value: &str, name: &str) -> Result<()> {
    if value.trim().is_empty()
        || value.len() > MAX_IDENTITY_BYTES
        || value.chars().any(char::is_control)
    {
        return Err(invalid(&format!("{name} is invalid")));
    }
    Ok(())
}

fn validate_query_keys(value: &Value) -> Result<()> {
    const ALLOWED: &[&str] = &[
        "cypher",
        "parameters",
        "valid_time",
        "max_rows",
        "max_scan_rows",
        "max_join_build_rows",
        "max_path_frontier",
        "max_expanded_edges",
        "max_sort_rows",
        "deadline_ms",
        "consistency",
    ];
    let object = value
        .as_object()
        .ok_or_else(|| invalid("query request is not an object"))?;
    if !object.contains_key("cypher") || object.keys().any(|key| !ALLOWED.contains(&key.as_str())) {
        return Err(invalid("query request has missing or unknown fields"));
    }
    Ok(())
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_shape_rejects_unknown_and_missing_fields() {
        assert!(validate_query_keys(&serde_json::json!({"cypher":"RETURN 1"})).is_ok());
        assert!(validate_query_keys(&serde_json::json!({"cypher":"RETURN 1","extra":1})).is_err());
        assert!(validate_query_keys(&serde_json::json!({"deadline_ms":1})).is_err());
    }

    #[test]
    fn manifest_schema_accepts_only_the_versioned_workload_shape() {
        let value = serde_json::json!({
            "schema_version": 1,
            "gate": "replication_hdd_foreground_input",
            "interference_mode": "foreground_query_read",
            "database_directory": "query-db",
            "tenant": "tenant-a",
            "maximum_operations": 100,
            "queries": [{"cypher":"RETURN 1"}]
        });
        assert!(serde_json::from_value::<WorkloadManifestWire>(value.clone()).is_ok());
        let mut unknown = value;
        unknown
            .as_object_mut()
            .unwrap()
            .insert("unknown".into(), Value::Bool(true));
        assert!(serde_json::from_value::<WorkloadManifestWire>(unknown).is_err());
    }
}
