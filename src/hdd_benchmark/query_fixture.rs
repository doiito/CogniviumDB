//! Production of bounded query and checkpoint foreground HDD fixtures.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use cognivium_common::{Deadline, Digest};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig, filesystem_capacity};
use cognivium_testkit::benchmark::replication_hdd_operational::{
    SelectionEvidence, read_selection,
};
use serde::Serialize;

use super::fixture_fs::{
    DirectoryGuard, persistent_directory, publish_directory, regular_file_bytes, require_absent,
    require_same_mount, sync_directory, write_json_create_new,
};
use super::foreground::{VerifiedQuery, query_correctness_digest};
use crate::engine::{Database, DatabaseAccessMode, DatabaseConfig};
use crate::model::{EvidenceInput, ObservationInput, ObservationStatus, QueryRequest, TypedValue};
use crate::{Error, Result};

const TENANT: &str = "cognivium-hdd-query-fixture";
const QUERY_DATABASE: &str = "query-db";
const CHECKPOINT_DATABASE: &str = "checkpoint-db";
const CAPACITY_EMERGENCY_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;
const FIXTURE_AMPLIFICATION: u64 = 8;
const FIXTURE_METADATA_RESERVE_BYTES: u64 = 256 * 1024 * 1024;
const MIN_PAYLOAD_BYTES: usize = 4 * 1024;
const MAX_PAYLOAD_BYTES: usize = 512 * 1024;
const MAX_LOGICAL_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const MAX_DATABASE_ENTRIES: usize = 1_000_000;
const MIN_DEADLINE_SECONDS: u64 = 60;
const MAX_DEADLINE_SECONDS: u64 = 24 * 60 * 60;
const MAXIMUM_OPERATIONS: u64 = 1_000_000;

#[derive(Debug, Clone)]
pub struct QueryFixtureConfig {
    pub selection: PathBuf,
    pub workspace: PathBuf,
    pub output_root: PathBuf,
    pub payload_bytes: usize,
    pub row_group_cache_bytes: usize,
    pub filter_cache_bytes: usize,
    pub checkpoint_payload_bytes: usize,
    pub deadline: Duration,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryFixtureReceipt {
    pub schema_version: u16,
    pub gate: &'static str,
    pub selection_digest: String,
    pub output_root: PathBuf,
    pub logical_fixture_bytes: u64,
    pub records: u64,
    pub database_bytes: u64,
    pub application_cache_bytes: u64,
    pub query_oracle_digests: Vec<String>,
}

#[derive(Debug, Clone)]
struct FixturePlan {
    selection_digest: String,
    minimum_logical_bytes: u64,
}

impl FixturePlan {
    fn from_selection(selection: &SelectionEvidence) -> Self {
        Self {
            selection_digest: selection.digest().into(),
            minimum_logical_bytes: selection.decoded_package_bytes(),
        }
    }
}

pub fn generate_query_fixture(config: QueryFixtureConfig) -> Result<QueryFixtureReceipt> {
    validate_config(&config)?;
    let selection = read_selection(&config.selection)?;
    generate_with_plan(config, FixturePlan::from_selection(&selection))
}

fn generate_with_plan(
    config: QueryFixtureConfig,
    plan: FixturePlan,
) -> Result<QueryFixtureReceipt> {
    validate_config(&config)?;
    let workspace = persistent_directory(&config.workspace, "fixture workspace")?;
    let output_parent_path = config
        .output_root
        .parent()
        .ok_or_else(|| invalid("fixture output root has no parent"))?;
    let output_parent = persistent_directory(output_parent_path, "fixture output parent")?;
    require_same_mount(&workspace, &output_parent)?;
    require_absent(&config.output_root, "fixture output root")?;
    let output_name = config
        .output_root
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| invalid("fixture output name is not UTF-8"))?;

    let cache_bytes = u64::try_from(
        config
            .row_group_cache_bytes
            .checked_add(config.filter_cache_bytes)
            .ok_or_else(|| invalid("application cache budget overflows"))?,
    )
    .map_err(|_| invalid("application cache budget exceeds wire width"))?;
    let target_logical_bytes = plan.minimum_logical_bytes.max(
        cache_bytes
            .checked_mul(2)
            .ok_or_else(|| invalid("cache multiple overflows"))?,
    );
    if target_logical_bytes > MAX_LOGICAL_BYTES {
        return Err(invalid("query fixture logical size exceeds its hard bound"));
    }
    let payload_bytes = u64::try_from(config.payload_bytes)
        .map_err(|_| invalid("payload bytes exceed wire width"))?;
    let records = target_logical_bytes.div_ceil(payload_bytes);
    let logical_fixture_bytes = records
        .checked_mul(payload_bytes)
        .ok_or_else(|| invalid("query fixture logical size overflows"))?;

    let requested_capacity = logical_fixture_bytes
        .checked_mul(FIXTURE_AMPLIFICATION)
        .and_then(|value| value.checked_add(FIXTURE_METADATA_RESERVE_BYTES))
        .ok_or_else(|| invalid("query fixture capacity bound overflows"))?;
    let capacity = filesystem_capacity(&output_parent).map_err(stable_error)?;
    let capacity_governor =
        DeviceIoGovernor::new(IoGovernorConfig::default()).map_err(stable_error)?;
    let _capacity = capacity_governor
        .reserve_capacity(
            capacity.available_bytes,
            requested_capacity,
            CAPACITY_EMERGENCY_RESERVE_BYTES,
        )
        .map_err(stable_error)?;

    let suffix = uuid::Uuid::now_v7();
    let final_stage = output_parent.join(format!(".{output_name}.{suffix}.next"));
    fs::create_dir(&final_stage)?;
    let mut final_guard = DirectoryGuard::new(final_stage.clone());
    sync_directory(&output_parent)?;

    let deadline = Deadline::after(config.deadline);
    let query_path = final_stage.join(QUERY_DATABASE);
    let mut database_config = configured_database(&query_path, &config);
    database_config.access_mode = DatabaseAccessMode::ReadWrite;
    let database = Database::open(database_config)?;
    for ordinal in 0..records {
        deadline.check().map_err(stable_error)?;
        let payload = deterministic_text(config.payload_bytes, &plan.selection_digest, ordinal)?;
        let response = database.ingest(
            TENANT,
            &format!("hdd-query-fixture-{ordinal:012}"),
            observation(ordinal, payload),
        )?;
        if response.status != ObservationStatus::Committed || response.idempotent_replay {
            return Err(invalid(
                "query fixture ingest was not a fresh committed observation",
            ));
        }
    }
    let checkpoint = database.checkpoint()?;
    if checkpoint.commit_seq != records || checkpoint.manifest_digest.is_empty() {
        return Err(invalid(
            "query fixture checkpoint does not cover every record",
        ));
    }
    database.verify()?;
    drop(database);

    let requests = fixture_queries(records)?;
    let mut read_config = configured_database(&query_path, &config);
    read_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let database = Database::open(read_config)?;
    let verified = database.verify()?;
    if verified.commit_seq != records {
        return Err(invalid("read-only query fixture head is incomplete"));
    }
    let mut oracle_digests = Vec::with_capacity(requests.len());
    for request in &requests {
        let response = database.query(TENANT, request)?;
        if response.rows.is_empty() {
            return Err(invalid(
                "query fixture oracle unexpectedly returned no rows",
            ));
        }
        oracle_digests.push(query_correctness_digest(&response)?.value);
        VerifiedQuery::capture(&database, TENANT, request.clone())?;
    }
    drop(database);

    let database_bytes = regular_file_bytes(&query_path, MAX_DATABASE_ENTRIES)?;
    if database_bytes <= cache_bytes {
        return Err(invalid(
            "query fixture physical database does not exceed the application cache budget",
        ));
    }

    let checkpoint_path = final_stage.join(CHECKPOINT_DATABASE);
    let checkpoint_database = Database::open(DatabaseConfig::new(&checkpoint_path))?;
    checkpoint_database.checkpoint()?;
    checkpoint_database.verify()?;
    drop(checkpoint_database);

    let query_manifest = QueryManifest {
        schema_version: 2,
        gate: "replication_hdd_foreground_input",
        interference_mode: "foreground_query_read",
        database_directory: QUERY_DATABASE,
        tenant: TENANT,
        maximum_operations: MAXIMUM_OPERATIONS,
        row_group_cache_bytes: config.row_group_cache_bytes,
        filter_cache_bytes: config.filter_cache_bytes,
        database_bytes,
        queries: &requests,
    };
    let checkpoint_manifest = CheckpointManifest {
        schema_version: 2,
        gate: "replication_hdd_foreground_input",
        interference_mode: "checkpoint_write",
        database_directory: CHECKPOINT_DATABASE,
        tenant: "cognivium-hdd-checkpoint-fixture",
        idempotency_prefix: "hdd-checkpoint-fixture",
        payload_bytes: config.checkpoint_payload_bytes,
        maximum_operations: MAXIMUM_OPERATIONS,
    };
    write_json_create_new(&final_stage.join("query.json"), &query_manifest)?;
    write_json_create_new(&final_stage.join("checkpoint.json"), &checkpoint_manifest)?;
    let receipt = QueryFixtureReceipt {
        schema_version: 1,
        gate: "replication_hdd_query_fixture",
        selection_digest: plan.selection_digest,
        output_root: config.output_root.clone(),
        logical_fixture_bytes,
        records,
        database_bytes,
        application_cache_bytes: cache_bytes,
        query_oracle_digests: oracle_digests,
    };
    write_json_create_new(&final_stage.join("receipt.json"), &receipt)?;
    sync_directory(&final_stage)?;
    sync_directory(&workspace)?;
    publish_directory(&output_parent, &final_stage, &config.output_root)?;
    final_guard.disarm();
    Ok(receipt)
}

fn configured_database(path: &Path, fixture: &QueryFixtureConfig) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path);
    config.storage.columnar.max_cached_row_group_bytes = fixture.row_group_cache_bytes;
    config.storage.columnar.max_filter_cache_bytes = fixture.filter_cache_bytes;
    config
}

fn observation(ordinal: u64, payload: String) -> ObservationInput {
    ObservationInput {
        subject: format!("hdd-query-entity-{ordinal:012}"),
        predicate: "contains-payload".into(),
        object: TypedValue::String(payload.clone()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:cognivium:hdd-query:{ordinal}"),
            content_hash: Digest::blake3(payload.as_bytes()).value,
            locator: format!("record:{ordinal}"),
            trust: 1.0,
        },
        text: payload,
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn deterministic_text(length: usize, selection_digest: &str, ordinal: u64) -> Result<String> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| invalid("query fixture payload allocation failed"))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium:hdd-query-fixture:v1\0");
    hasher.update(selection_digest.as_bytes());
    hasher.update(&ordinal.to_le_bytes());
    let digest = hasher.finalize();
    let mut state = u64::from_le_bytes(
        digest.as_bytes()[..8]
            .try_into()
            .map_err(|_| invalid("query fixture entropy seed is invalid"))?,
    ) | 1;
    for _ in 0..length {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        bytes.push(33 + (state % 94) as u8);
    }
    String::from_utf8(bytes).map_err(|_| invalid("query fixture text is not UTF-8"))
}

fn fixture_queries(records: u64) -> Result<Vec<QueryRequest>> {
    if records < 2 {
        return Err(invalid("query fixture requires at least two records"));
    }
    let middle = records / 2;
    let upper = middle.saturating_add(32).min(records);
    let scan_rows = usize::try_from(records)
        .map_err(|_| invalid("query fixture record count exceeds this platform"))?;
    let request =
        |cypher: &str, parameters: BTreeMap<String, serde_json::Value>, max_rows| QueryRequest {
            cypher: cypher.into(),
            parameters,
            valid_time: Some(0),
            max_rows,
            max_scan_rows: scan_rows,
            max_join_build_rows: 64,
            max_path_frontier: 64,
            max_expanded_edges: 64,
            max_sort_rows: 1024,
            deadline_ms: 30_000,
            consistency: "strict".into(),
        };
    let subject = |ordinal| format!("hdd-query-entity-{ordinal:012}");
    Ok(vec![
        request(
            "MATCH (c:Claim) WHERE c.subject = $subject RETURN c.id, c.subject LIMIT 1",
            BTreeMap::from([("subject".into(), subject(middle).into())]),
            1,
        ),
        request(
            "MATCH (c:Claim) WHERE c.subject >= $lower AND c.subject < $upper RETURN c.id, c.subject ORDER BY c.subject LIMIT 32",
            BTreeMap::from([
                ("lower".into(), subject(middle).into()),
                ("upper".into(), subject(upper).into()),
            ]),
            32,
        ),
        request(
            "MATCH (c:Claim) WHERE c.subject = $subject RETURN c.subject, c.object ORDER BY c.subject LIMIT 1",
            BTreeMap::from([("subject".into(), subject(middle).into())]),
            1,
        ),
    ])
}

fn validate_config(config: &QueryFixtureConfig) -> Result<()> {
    for (name, path) in [
        ("selection", &config.selection),
        ("workspace", &config.workspace),
        ("output root", &config.output_root),
    ] {
        if !path.is_absolute() || path.to_str().is_none() {
            return Err(invalid(&format!("{name} must be an absolute UTF-8 path")));
        }
    }
    if !(MIN_PAYLOAD_BYTES..=MAX_PAYLOAD_BYTES).contains(&config.payload_bytes)
        || !(MIN_PAYLOAD_BYTES..=MAX_PAYLOAD_BYTES).contains(&config.checkpoint_payload_bytes)
        || config.row_group_cache_bytes == 0
        || config.filter_cache_bytes == 0
        || !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&config.deadline.as_secs())
    {
        return Err(invalid(
            "query fixture configuration is outside hard bounds",
        ));
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct QueryManifest<'a> {
    schema_version: u16,
    gate: &'static str,
    interference_mode: &'static str,
    database_directory: &'static str,
    tenant: &'static str,
    maximum_operations: u64,
    row_group_cache_bytes: usize,
    filter_cache_bytes: usize,
    database_bytes: u64,
    queries: &'a [QueryRequest],
}

#[derive(Debug, Serialize)]
struct CheckpointManifest {
    schema_version: u16,
    gate: &'static str,
    interference_mode: &'static str,
    database_directory: &'static str,
    tenant: &'static str,
    idempotency_prefix: &'static str,
    payload_bytes: usize,
    maximum_operations: u64,
}

fn stable_error(error: cognivium_common::StableError) -> Error {
    Error::CodedConflict {
        code: error.code,
        message: error.message,
    }
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_and_query_shapes_are_deterministic_and_cover_payload() {
        assert_eq!(
            deterministic_text(4096, &"a".repeat(64), 7).unwrap(),
            deterministic_text(4096, &"a".repeat(64), 7).unwrap()
        );
        let queries = fixture_queries(64).unwrap();
        assert_eq!(queries.len(), 3);
        assert!(queries[1].cypher.contains(">= $lower"));
        assert!(queries[2].cypher.contains("c.object"));
    }

    #[test]
    fn query_and_checkpoint_fixture_is_verified_and_atomically_published() {
        let temporary = tempfile::tempdir_in("target").unwrap();
        let root = fs::canonicalize(temporary.path()).unwrap();
        let workspace = root.join("workspace");
        fs::create_dir(&workspace).unwrap();
        let output = root.join("foreground");
        let config = QueryFixtureConfig {
            selection: root.join("unused-selection.json"),
            workspace,
            output_root: output.clone(),
            payload_bytes: MIN_PAYLOAD_BYTES,
            row_group_cache_bytes: 1,
            filter_cache_bytes: 1,
            checkpoint_payload_bytes: MIN_PAYLOAD_BYTES,
            deadline: Duration::from_secs(MIN_DEADLINE_SECONDS),
        };
        let receipt = generate_with_plan(
            config.clone(),
            FixturePlan {
                selection_digest: "a".repeat(64),
                minimum_logical_bytes: 4 * MIN_PAYLOAD_BYTES as u64,
            },
        )
        .unwrap();
        assert_eq!(receipt.records, 4);
        assert!(receipt.database_bytes > receipt.application_cache_bytes);
        assert_eq!(receipt.query_oracle_digests.len(), 3);
        assert!(output.join("query.json").is_file());
        assert!(output.join("checkpoint.json").is_file());
        assert!(output.join(QUERY_DATABASE).is_dir());
        assert!(output.join(CHECKPOINT_DATABASE).is_dir());
        assert!(
            generate_with_plan(
                config,
                FixturePlan {
                    selection_digest: "a".repeat(64),
                    minimum_logical_bytes: 4 * MIN_PAYLOAD_BYTES as u64,
                },
            )
            .is_err()
        );
    }
}
