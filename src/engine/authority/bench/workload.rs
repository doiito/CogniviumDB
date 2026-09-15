use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::super::*;
use super::config::{BenchConfig, CodecArm};

const TARGET_COMPRESSIBLE: &str = "tenant-000";
const TARGET_HIGH_ENTROPY: &str = "tenant-001";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkloadCase {
    BaseCurrentCompressible,
    BaseCurrentHighEntropy,
    BaseHistoricalCompressible,
    MixedCurrentCompressible,
    MixedCurrentHighEntropy,
    MixedHistoricalCompressible,
    OrderedMixedCurrent,
}

impl WorkloadCase {
    pub(super) const BASE: [Self; 3] = [
        Self::BaseCurrentCompressible,
        Self::BaseCurrentHighEntropy,
        Self::BaseHistoricalCompressible,
    ];
    pub(super) const MIXED: [Self; 4] = [
        Self::MixedCurrentCompressible,
        Self::MixedCurrentHighEntropy,
        Self::MixedHistoricalCompressible,
        Self::OrderedMixedCurrent,
    ];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::BaseCurrentCompressible => "base_current_compressible_count",
            Self::BaseCurrentHighEntropy => "base_current_high_entropy_count",
            Self::BaseHistoricalCompressible => "base_historical_compressible_count",
            Self::MixedCurrentCompressible => "mixed_current_compressible_count",
            Self::MixedCurrentHighEntropy => "mixed_current_high_entropy_count",
            Self::MixedHistoricalCompressible => "mixed_historical_compressible_count",
            Self::OrderedMixedCurrent => "mixed_current_ordered_ids",
        }
    }

    pub(super) const fn tenant(self) -> &'static str {
        match self {
            Self::BaseCurrentHighEntropy | Self::MixedCurrentHighEntropy => TARGET_HIGH_ENTROPY,
            _ => TARGET_COMPRESSIBLE,
        }
    }

    pub(super) const fn ordered(self) -> bool {
        matches!(self, Self::OrderedMixedCurrent)
    }

    pub(super) const fn historical(self) -> bool {
        matches!(
            self,
            Self::BaseHistoricalCompressible | Self::MixedHistoricalCompressible
        )
    }

    pub(super) const fn mixed(self) -> bool {
        matches!(
            self,
            Self::MixedCurrentCompressible
                | Self::MixedCurrentHighEntropy
                | Self::MixedHistoricalCompressible
                | Self::OrderedMixedCurrent
        )
    }
}

pub(super) struct Fixture {
    _directory: tempfile::TempDir,
    pub(super) db: Database,
    pub(super) codec: CodecArm,
    pub(super) base_snapshot: u64,
    pub(super) historical_snapshot: u64,
    pub(super) mixed_snapshot: Option<u64>,
    records: usize,
    tenants: usize,
    payload_bytes: usize,
    data_digest: String,
    base_file_bytes: u64,
    root: PathBuf,
}

impl Fixture {
    pub(super) fn build(config: &BenchConfig, codec: CodecArm) -> Self {
        let directory = tempfile::Builder::new()
            .prefix(&format!("authority-{}-", codec.name()))
            .tempdir_in(&config.root)
            .unwrap();
        let root = directory.path().to_owned();
        let mut database_config = DatabaseConfig::new(&root);
        database_config.storage.columnar.payload_compression = codec.compression();
        database_config.storage.columnar.row_group_rows = 128;
        database_config.storage.columnar.max_cached_row_groups = 1;
        database_config.storage.columnar.max_cached_row_group_bytes = 1;
        let db = Database::open(database_config.clone()).unwrap();
        let mut digest = blake3::Hasher::new();
        for ordinal in 0..config.records {
            let tenant = tenant(ordinal, config.tenants);
            let id = resource_id(ordinal);
            let body = payload(ordinal, &tenant, config.payload_bytes);
            digest.update(&(ordinal as u64).to_le_bytes());
            digest.update(tenant.as_bytes());
            digest.update(&body);
            db.upsert_resource(
                &tenant,
                &format!("authority-seed-{ordinal:08}"),
                &request(&id, None, body, 1),
            )
            .unwrap();
        }
        let base_snapshot = db.metrics().unwrap().commit_seq;
        let historical_snapshot = (base_snapshot / 2).max(1);
        db.checkpoint().unwrap();
        drop(db);
        let base_file_bytes = directory_bytes(&root).unwrap();
        let db = Database::open(database_config).unwrap();
        Self {
            _directory: directory,
            db,
            codec,
            base_snapshot,
            historical_snapshot,
            mixed_snapshot: None,
            records: config.records,
            tenants: config.tenants,
            payload_bytes: config.payload_bytes,
            data_digest: digest.finalize().to_hex().to_string(),
            base_file_bytes,
            root,
        }
    }

    pub(super) fn apply_mixed_history(&mut self) {
        assert!(self.mixed_snapshot.is_none());
        for ordinal in 0..self.records {
            let tenant = tenant(ordinal, self.tenants);
            let id = resource_id(ordinal);
            if ordinal % 20 == 0 {
                self.db
                    .delete_resource(
                        &tenant,
                        &id,
                        &format!("authority-delete-{ordinal:08}"),
                        &DeleteRequest {
                            expected_version: 1,
                            reason: "typed HDD benchmark deterministic delete".into(),
                        },
                    )
                    .unwrap();
            } else if ordinal % 10 == 0 {
                let body = payload(ordinal ^ 0x5a5a, &tenant, self.payload_bytes);
                self.db
                    .upsert_resource(
                        &tenant,
                        &format!("authority-update-{ordinal:08}"),
                        &request(&id, Some(1), body, 2),
                    )
                    .unwrap();
            }
        }
        for extra in 0..self.records.div_ceil(20) {
            let ordinal = self.records + extra;
            let tenant = tenant(ordinal, self.tenants);
            let id = resource_id(ordinal);
            self.db
                .upsert_resource(
                    &tenant,
                    &format!("authority-new-{ordinal:08}"),
                    &request(&id, None, payload(ordinal, &tenant, self.payload_bytes), 1),
                )
                .unwrap();
        }
        self.mixed_snapshot = Some(self.db.metrics().unwrap().commit_seq);
    }

    pub(super) fn snapshot(&self, case: WorkloadCase) -> u64 {
        match case {
            WorkloadCase::BaseHistoricalCompressible => self.historical_snapshot,
            WorkloadCase::MixedHistoricalCompressible => self.base_snapshot,
            _ if case.mixed() => self.mixed_snapshot.expect("mixed fixture not prepared"),
            _ => self.base_snapshot,
        }
    }

    pub(super) fn request(&self, case: WorkloadCase) -> QueryRequest {
        let snapshot = self.snapshot(case);
        let projection = if case.ordered() {
            "RETURN r.id ORDER BY r.id LIMIT 256"
        } else {
            "RETURN COUNT(*) LIMIT 1"
        };
        QueryRequest {
            cypher: format!(
                "EXPLAIN ANALYZE MATCH (r:Resource) AS OF SYSTEM TIME {snapshot} {projection}"
            ),
            parameters: BTreeMap::new(),
            valid_time: Some(1),
            max_rows: if case.ordered() { 256 } else { 1 },
            max_scan_rows: 10_000_000,
            max_join_build_rows: 1,
            max_path_frontier: 1,
            max_expanded_edges: 1,
            max_sort_rows: 1_000_000,
            deadline_ms: 30_000,
            consistency: "strict".into(),
        }
    }

    pub(super) fn report(&self) -> Value {
        let usage = self.db.storage.maintenance_snapshot().unwrap();
        json!({
            "data_digest":self.data_digest,
            "base_snapshot":self.base_snapshot,
            "historical_snapshot":self.historical_snapshot,
            "mixed_snapshot":self.mixed_snapshot,
            "base_directory_bytes":self.base_file_bytes,
            "current_directory_bytes":directory_bytes(&self.root).unwrap(),
            "base_rows":usage.base_rows,
            "base_bytes":usage.base_bytes,
            "run_files":usage.levels.iter().map(|level| level.runs).sum::<usize>(),
            "memtable_rows":usage.memtable_rows,
            "payload_compression":self.codec.name(),
            "source_schema_summary_available_groups":usage.source_schema_summary_available_groups,
            "source_schema_summary_unavailable_groups":usage.source_schema_summary_unavailable_groups,
            "source_schema_summary_retained_bytes":usage.source_schema_summary_retained_bytes,
        })
    }
}

fn request(
    id: &str,
    expected_version: Option<u64>,
    body: Vec<u8>,
    revision: u64,
) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Resource {
            iri: format!("urn:authority:{id}:{revision}"),
            types: vec!["authority-hdd-benchmark".into()],
            scope: "benchmark".into(),
        },
        attributes: BTreeMap::from([
            ("valid_from".into(), json!(0)),
            ("valid_to".into(), json!(i64::MAX)),
            ("body".into(), json!(String::from_utf8_lossy(&body))),
            ("revision".into(), json!(revision)),
        ]),
        expected_version,
    }
}

fn tenant(ordinal: usize, tenants: usize) -> String {
    format!("tenant-{:03}", ordinal % tenants)
}

fn resource_id(ordinal: usize) -> String {
    format!("authority-resource-{ordinal:010}")
}

fn payload(ordinal: usize, tenant: &str, bytes: usize) -> Vec<u8> {
    let compressible =
        tenant == TARGET_COMPRESSIBLE || tenant.as_bytes().last().is_some_and(|byte| byte % 2 == 0);
    let mut output = vec![0_u8; bytes];
    let mut seed = (ordinal as u64) ^ 0x9e37_79b9_7f4a_7c15;
    const TEMPLATE: &[u8] =
        br#"{\"kind\":\"resource\",\"scope\":\"knowledge\",\"status\":\"active\"}"#;
    for (index, byte) in output.iter_mut().enumerate() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        *byte = if compressible {
            TEMPLATE[index % TEMPLATE.len()]
        } else {
            b'!' + (seed % 94) as u8
        };
    }
    output
}

fn directory_bytes(path: &Path) -> std::io::Result<u64> {
    fs::read_dir(path)?.try_fold(0_u64, |total, entry| {
        let entry = entry?;
        let metadata = entry.metadata()?;
        let bytes = if metadata.is_dir() {
            directory_bytes(&entry.path())?
        } else {
            metadata.len()
        };
        total
            .checked_add(bytes)
            .ok_or_else(|| std::io::Error::other("fixture byte total overflow"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workload_cases_bind_snapshot_class_and_oracle_shape() {
        assert!(WorkloadCase::MixedHistoricalCompressible.historical());
        assert!(WorkloadCase::OrderedMixedCurrent.ordered());
        assert_eq!(
            WorkloadCase::BaseCurrentHighEntropy.tenant(),
            TARGET_HIGH_ENTROPY
        );
        assert_eq!(WorkloadCase::BASE.len() + WorkloadCase::MIXED.len(), 7);
    }

    #[test]
    fn payload_corpus_separates_compressible_and_entropy_tenants() {
        let compressible = payload(7, TARGET_COMPRESSIBLE, 4096);
        let entropy = payload(7, TARGET_HIGH_ENTROPY, 4096);
        assert_ne!(compressible, entropy);
        assert!(
            compressible
                .windows(64)
                .any(|pair| pair == &compressible[..64])
        );
    }
}
