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
use super::fixture_fs::regular_file_bytes;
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
const MAX_DATABASE_ENTRIES: usize = 1_000_000;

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
    row_group_cache_bytes: Option<usize>,
    filter_cache_bytes: Option<usize>,
    database_bytes: Option<u64>,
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
    if !matches!(wire.schema_version, 1 | 2)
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
            if wire.schema_version == 1
                && (wire.row_group_cache_bytes.is_some()
                    || wire.filter_cache_bytes.is_some()
                    || wire.database_bytes.is_some())
            {
                return Err(invalid(
                    "version 1 query manifest contains version 2 fields",
                ));
            }
            let cache_contract = match wire.schema_version {
                1 => None,
                2 => Some(QueryCacheContract {
                    row_group_bytes: wire
                        .row_group_cache_bytes
                        .ok_or_else(|| invalid("query row-group cache bound is missing"))?,
                    filter_bytes: wire
                        .filter_cache_bytes
                        .ok_or_else(|| invalid("query filter cache bound is missing"))?,
                    database_bytes: wire
                        .database_bytes
                        .ok_or_else(|| invalid("query database byte count is missing"))?,
                }),
                _ => unreachable!(),
            };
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
                cache_contract,
            )
        }
        OperationalInterferenceMode::CheckpointWrite => {
            if wire.queries.is_some()
                || wire.row_group_cache_bytes.is_some()
                || wire.filter_cache_bytes.is_some()
                || wire.database_bytes.is_some()
            {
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

#[derive(Debug, Clone, Copy)]
struct QueryCacheContract {
    row_group_bytes: usize,
    filter_bytes: usize,
    database_bytes: u64,
}

fn build_query(
    environment: &OperationalEnvironmentEvidence,
    root: &Path,
    database_directory: &str,
    tenant: String,
    maximum_operations: u64,
    queries: Vec<Value>,
    cache_contract: Option<QueryCacheContract>,
) -> Result<Box<dyn ForegroundWorkload>> {
    validate_identity(&tenant, "query tenant")?;
    if queries.is_empty() || queries.len() > MAX_QUERY_COUNT {
        return Err(invalid("query set size is outside hard bounds"));
    }
    let database_path = resolve_database_directory(root, database_directory)?;
    environment.require_same_mount(&database_path)?;
    let mut config = DatabaseConfig::new(&database_path);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    if let Some(contract) = cache_contract {
        let cache_bytes = contract
            .row_group_bytes
            .checked_add(contract.filter_bytes)
            .ok_or_else(|| invalid("query cache bound overflows"))?;
        let actual_bytes = regular_file_bytes(&database_path, MAX_DATABASE_ENTRIES)?;
        if contract.row_group_bytes == 0
            || contract.filter_bytes == 0
            || contract.database_bytes != actual_bytes
            || actual_bytes <= u64::try_from(cache_bytes).unwrap_or(u64::MAX)
        {
            return Err(invalid(
                "query database does not satisfy its physical cache-overflow contract",
            ));
        }
        config.storage.columnar.max_cached_row_group_bytes = contract.row_group_bytes;
        config.storage.columnar.max_filter_cache_bytes = contract.filter_bytes;
    }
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

        let version_two = serde_json::json!({
            "schema_version": 2,
            "gate": "replication_hdd_foreground_input",
            "interference_mode": "foreground_query_read",
            "database_directory": "query-db",
            "tenant": "tenant-a",
            "maximum_operations": 100,
            "row_group_cache_bytes": 1024,
            "filter_cache_bytes": 512,
            "database_bytes": 4096,
            "queries": [{"cypher":"RETURN 1"}]
        });
        let parsed: WorkloadManifestWire = serde_json::from_value(version_two).unwrap();
        assert_eq!(parsed.schema_version, 2);
        assert_eq!(parsed.database_bytes, Some(4096));
    }
}
