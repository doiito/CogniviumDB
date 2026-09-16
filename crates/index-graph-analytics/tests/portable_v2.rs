#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::GraphAnalyticsQuery;
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation, ExternalBuildSourceShape,
    GraphEdgeDelta, IndexDelta, IndexDeltaSource, IndexDescriptor, IndexIntegrityDepth,
    IndexProvider, IndexWatermark, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_graph_analytics::PagedGraphAnalyticsIndexProvider;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

const FIXTURE_ENV: &str = "COGNIVIUM_GRAPH_V2_FIXTURE_ROOT";
const LOCAL_FIXTURE_ENV: &str = "COGNIVIUM_GRAPH_V2_LOCAL_FIXTURE_ROOT";
const SOURCE_ARCH_ENV: &str = "COGNIVIUM_GRAPH_V2_SOURCE_ARCH";
const LOCATOR_FILE: &str = "GRAPH_V2_FIXTURE.json";
const SNAPSHOT: CommitSeq = CommitSeq(9);

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FixtureLocator {
    schema_version: u16,
    producer_architecture: String,
    descriptor: IndexDescriptor,
    canonical_config: String,
    key: ArtifactKey,
    manifest_digest: Digest,
}

#[derive(Debug)]
struct VecSource {
    shape: ExternalBuildSourceShape,
    values: std::vec::IntoIter<IndexDelta>,
}

impl IndexDeltaSource for VecSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

#[test]
#[ignore = "executed explicitly by the native cross-architecture CI gate"]
fn produce_portable_graph_v2_fixture() {
    let root = producer_root().unwrap();
    let provider = PagedGraphAnalyticsIndexProvider::default();
    let canonical = normalized_config(&provider).unwrap();
    let descriptor = descriptor(&provider, &canonical).unwrap();
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let values = fixture_deltas().unwrap();
    let mut source = VecSource {
        shape: source_shape(&values).unwrap(),
        values: values.into_iter(),
    };
    let seed = manifest_seed(&descriptor, key.clone()).unwrap();
    let store = LocalArtifactStore::open(&root).unwrap();
    let published = IndexMemoryRuntime::isolated(512 * 1024 * 1024)
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &canonical,
            &store,
            seed,
            &mut source,
        )
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 6);
    assert_eq!(published.output.verification.checked_files, 6);
    assert_eq!(published.output.receipt.output_records, 4);

    let locator = FixtureLocator {
        schema_version: 1,
        producer_architecture: native_architecture().unwrap().into(),
        descriptor,
        canonical_config: String::from_utf8(canonical).unwrap(),
        key,
        manifest_digest: published.manifest.manifest_digest,
    };
    write_locator(&root, &locator).unwrap();
}

#[test]
#[ignore = "executed explicitly by the native cross-architecture CI gate"]
fn consume_portable_graph_v2_fixture() {
    let peer_root = consumer_root(FIXTURE_ENV).unwrap();
    let local_root = consumer_root(LOCAL_FIXTURE_ENV).unwrap();
    let peer = read_locator(&peer_root).unwrap();
    let local = read_locator(&local_root).unwrap();
    let expected_source = env::var(SOURCE_ARCH_ENV).expect("source architecture is required");
    let consumer_arch = native_architecture().unwrap();

    assert_eq!(peer.producer_architecture, expected_source);
    assert_ne!(peer.producer_architecture, consumer_arch);
    assert_eq!(local.producer_architecture, consumer_arch);
    assert_eq!(peer.descriptor, local.descriptor);
    assert_eq!(peer.canonical_config, local.canonical_config);
    assert_eq!(peer.key, local.key);
    assert_eq!(peer.manifest_digest, local.manifest_digest);

    let provider = PagedGraphAnalyticsIndexProvider::default();
    let canonical = peer.canonical_config.as_bytes();
    assert_eq!(provider.normalize_config(canonical).unwrap(), canonical);
    assert_eq!(
        provider.validate(canonical).unwrap(),
        peer.descriptor.config_digest
    );
    let store = LocalArtifactStore::open(&peer_root).unwrap();
    let snapshot = store.open_range(&peer.key, &peer.manifest_digest).unwrap();
    let index = IndexMemoryRuntime::isolated(512 * 1024 * 1024)
        .open_range(&provider, peer.descriptor, canonical, snapshot)
        .unwrap();
    index.verify().unwrap();

    for (job, tenant, expected_rows) in [
        ("rank", "tenant-a", 2),
        ("ppr", "tenant-a", 2),
        ("wcc", "tenant-a", 2),
        ("community", "tenant-b", 2),
        ("leiden", "tenant-a", 2),
        ("degree", "tenant-b", 2),
        ("similarity", "tenant-b", 1),
    ] {
        let response = index
            .graph_analytics(
                &GraphAnalyticsQuery {
                    tenant: TenantId::parse(tenant).unwrap(),
                    job_id: job.into(),
                    offset: 0,
                    limit: 10,
                    expected_source_snapshot: Some(SNAPSHOT),
                },
                &mut ResourceBudget::new(
                    10,
                    1024 * 1024 * 1024,
                    Deadline::after(Duration::from_secs(10)),
                ),
            )
            .unwrap();
        assert_eq!(response.rows.len(), expected_rows, "job {job}");
        assert_eq!(response.metadata.source_snapshot, SNAPSHOT);
        assert!(!response.stale);
    }

    let artifact_bytes = index.statistics().unwrap().bytes;
    let scrub = index
        .scrub(&mut ResourceBudget::new(
            1,
            1024 * 1024 * 1024,
            Deadline::after(Duration::from_secs(10)),
        ))
        .unwrap();
    assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(scrub.checked_files, 6);
    assert_eq!(scrub.checked_entries, 4);
    assert_eq!(scrub.checked_bytes, artifact_bytes);
    assert!(scrub.checked_pages > 4);
}

fn normalized_config(provider: &PagedGraphAnalyticsIndexProvider) -> Result<Vec<u8>> {
    let requested = serde_json::json!({
        "analytics": {
            "max_vertices": 100,
            "max_edges": 100,
            "max_result_rows": 100,
            "jobs": [
                {"algorithm": "page_rank", "job_id": "rank"},
                {
                    "algorithm": "personalized_page_rank",
                    "job_id": "ppr",
                    "tenant": "tenant-a",
                    "seeds": [{"vertex": "a", "weight": 1.0}]
                },
                {"algorithm": "weakly_connected_components", "job_id": "wcc"},
                {"algorithm": "louvain", "job_id": "community"},
                {"algorithm": "leiden", "job_id": "leiden"},
                {
                    "algorithm": "centrality",
                    "job_id": "degree",
                    "kind": "total_degree",
                    "mode": "exact"
                },
                {
                    "algorithm": "similarity",
                    "job_id": "similarity",
                    "tenant": "tenant-b",
                    "metric": "jaccard",
                    "pairs": [{"left": "x", "right": "y"}]
                }
            ]
        },
        "external": {
            "run_memory_bytes": 4194304,
            "fan_in": 2,
            "maximum_runs": 128,
            "maximum_scratch_bytes": 268435456,
            "maximum_final_bytes": 134217728
        }
    });
    provider.normalize_config(&serde_json::to_vec(&requested).map_err(json_error)?)
}

fn descriptor(
    provider: &PagedGraphAnalyticsIndexProvider,
    canonical: &[u8],
) -> Result<IndexDescriptor> {
    Ok(IndexDescriptor {
        id: IndexId::parse("portable-graph-v2")?,
        provider: provider.provider_id(),
        domain: Domain::Node,
        capabilities: provider.capabilities(),
        format: provider.preferred_format(),
        generation: Generation(1),
        config_digest: provider.validate(canonical)?,
    })
}

fn manifest_seed(descriptor: &IndexDescriptor, key: ArtifactKey) -> Result<ArtifactManifestSeed> {
    Ok(ArtifactManifestSeed {
        format: descriptor.format,
        key,
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(descriptor)?,
        config_digest: descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: SNAPSHOT,
            delta_seq: SNAPSHOT,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    })
}

fn fixture_deltas() -> Result<Vec<IndexDelta>> {
    Ok(vec![
        delta("tenant-a", "a-b", "a", "b")?,
        delta("tenant-a", "b-a", "b", "a")?,
        delta("tenant-b", "x-y", "x", "y")?,
        delta("tenant-b", "y-x", "y", "x")?,
    ])
}

fn delta(tenant: &str, claim: &str, source: &str, destination: &str) -> Result<IndexDelta> {
    Ok(IndexDelta {
        commit_seq: SNAPSHOT,
        tenant: TenantId::parse(tenant)?,
        resource_id: ResourceId::parse(claim)?,
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: Some(GraphEdgeDelta {
            source: ResourceId::parse(source)?,
            destination: Some(ResourceId::parse(destination)?),
            relationship_type: "related".into(),
            valid_from: 0,
            valid_to: None,
        }),
    })
}

fn source_shape(values: &[IndexDelta]) -> Result<ExternalBuildSourceShape> {
    let sizes = values
        .iter()
        .map(index_delta_memory_bytes)
        .collect::<Result<Vec<_>>>()?;
    Ok(ExternalBuildSourceShape {
        snapshot: SNAPSHOT,
        maximum_records: values.len() as u64,
        maximum_input_bytes: sizes.iter().sum(),
        maximum_record_bytes: sizes.iter().copied().max().unwrap_or(0),
        maximum_text_bytes: 0,
    })
}

fn producer_root() -> Result<PathBuf> {
    let root = absolute_root(FIXTURE_ENV)?;
    if root.exists() {
        return Err(invalid_path("producer root must not already exist"));
    }
    let parent = root
        .parent()
        .ok_or_else(|| invalid_path("producer root requires a parent"))?;
    if !parent.is_dir() {
        return Err(invalid_path(
            "producer parent must be an existing directory",
        ));
    }
    Ok(root)
}

fn consumer_root(variable: &str) -> Result<PathBuf> {
    let root = absolute_root(variable)?;
    let metadata = fs::symlink_metadata(&root).map_err(path_io)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(invalid_path("consumer root must be a real directory"));
    }
    Ok(root)
}

fn absolute_root(variable: &str) -> Result<PathBuf> {
    let root = PathBuf::from(
        env::var_os(variable).ok_or_else(|| invalid_path(format!("{variable} is required")))?,
    );
    if !root.is_absolute() || root == Path::new("/") {
        return Err(invalid_path(
            "fixture root must be an absolute non-root path",
        ));
    }
    Ok(root)
}

fn write_locator(root: &Path, locator: &FixtureLocator) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(locator).map_err(json_error)?;
    if bytes.len() > 64 * 1024 {
        return Err(invalid_path("fixture locator exceeds 64 KiB"));
    }
    let mut file = File::create(root.join(LOCATOR_FILE)).map_err(path_io)?;
    file.write_all(&bytes).map_err(path_io)?;
    file.sync_all().map_err(path_io)?;
    File::open(root)
        .and_then(|directory| directory.sync_all())
        .map_err(path_io)
}

fn read_locator(root: &Path) -> Result<FixtureLocator> {
    let path = root.join(LOCATOR_FILE);
    let metadata = fs::symlink_metadata(&path).map_err(path_io)?;
    if !metadata.is_file() || metadata.file_type().is_symlink() || metadata.len() > 64 * 1024 {
        return Err(invalid_path(
            "fixture locator must be a bounded regular file",
        ));
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    File::open(path)
        .and_then(|mut file| file.read_to_end(&mut bytes))
        .map_err(path_io)?;
    let locator: FixtureLocator = serde_json::from_slice(&bytes).map_err(json_error)?;
    if locator.schema_version != 1 {
        return Err(invalid_path("unsupported fixture locator schema"));
    }
    Ok(locator)
}

fn native_architecture() -> Result<&'static str> {
    match env::consts::ARCH {
        "x86_64" => Ok("x86-64"),
        "aarch64" => Ok("arm64"),
        _ => Err(StableError::new(
            "UNSUPPORTED_NATIVE_ARCHITECTURE",
            "graph v2 portability gate requires x86-64 or ARM64",
        )),
    }
}

fn invalid_path(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_GRAPH_V2_FIXTURE_PATH", message)
}

fn path_io(error: std::io::Error) -> StableError {
    StableError::new("GRAPH_V2_FIXTURE_IO", error.to_string())
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("GRAPH_V2_FIXTURE_JSON", error.to_string())
}
