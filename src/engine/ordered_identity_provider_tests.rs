use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::SharedMemoryBudget;
use cognivium_index_ordered::{
    OrderedIdentity, OrderedIdentityDirectory, OrderedIdentityIndex, OrderedIdentityIndexSnapshot,
    OrderedIdentityProvider, OrderedIdentityProviderKey, OrderedIdentityProviderRegistry,
    OrderedIdentityReadSnapshot,
};
use cognivium_types::CommitSeq;

use super::*;

#[derive(Debug, Default)]
struct ProviderCalls {
    rebuilds: AtomicU64,
    empty: AtomicU64,
    applies: AtomicU64,
}

#[derive(Debug)]
struct TestProvider {
    key: OrderedIdentityProviderKey,
    reported_key: OrderedIdentityProviderKey,
    reported_watermark: Option<CommitSeq>,
    reject_rebuild: bool,
    calls: Arc<ProviderCalls>,
}

#[derive(Debug)]
struct TestDirectory {
    inner: OrderedIdentityIndex,
    reported_key: OrderedIdentityProviderKey,
    reported_watermark: Option<CommitSeq>,
    calls: Arc<ProviderCalls>,
}

impl OrderedIdentityDirectory for TestDirectory {
    fn apply_commit_fallible(
        &self,
        commit: CommitSeq,
        identities: &mut dyn Iterator<Item = cognivium_common::Result<OrderedIdentity>>,
    ) -> cognivium_common::Result<OrderedIdentityIndexSnapshot> {
        self.calls.applies.fetch_add(1, Ordering::Relaxed);
        let mut snapshot = self.inner.apply_commit_fallible(commit, identities)?;
        snapshot.provider = self.reported_key.clone();
        if let Some(watermark) = self.reported_watermark {
            snapshot.watermark = watermark;
        }
        Ok(snapshot)
    }

    fn capture(
        &self,
        expected: CommitSeq,
    ) -> cognivium_common::Result<Box<dyn OrderedIdentityReadSnapshot>> {
        Ok(Box::new(self.inner.capture(expected)?))
    }

    fn snapshot(&self) -> cognivium_common::Result<OrderedIdentityIndexSnapshot> {
        let mut snapshot = self.inner.snapshot()?;
        snapshot.provider = self.reported_key.clone();
        if let Some(watermark) = self.reported_watermark {
            snapshot.watermark = watermark;
        }
        Ok(snapshot)
    }
}

impl OrderedIdentityProvider for TestProvider {
    fn key(&self) -> OrderedIdentityProviderKey {
        self.key.clone()
    }

    fn empty(
        &self,
        memory: SharedMemoryBudget,
    ) -> cognivium_common::Result<Arc<dyn OrderedIdentityDirectory>> {
        self.calls.empty.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(TestDirectory {
            inner: OrderedIdentityIndex::empty(memory),
            reported_key: self.reported_key.clone(),
            reported_watermark: self.reported_watermark,
            calls: self.calls.clone(),
        }))
    }

    fn rebuild_fallible(
        &self,
        memory: SharedMemoryBudget,
        watermark: CommitSeq,
        identities: &mut dyn Iterator<Item = cognivium_common::Result<OrderedIdentity>>,
    ) -> cognivium_common::Result<Arc<dyn OrderedIdentityDirectory>> {
        self.calls.rebuilds.fetch_add(1, Ordering::Relaxed);
        if self.reject_rebuild {
            return Err(cognivium_common::StableError {
                code: "TEST_ORDERED_IDENTITY_REBUILD_PRESSURE".into(),
                message: "injected retryable rebuild pressure".into(),
                retryable: true,
            });
        }
        Ok(Arc::new(TestDirectory {
            inner: OrderedIdentityIndex::rebuild_fallible(memory, watermark, identities)?,
            reported_key: self.reported_key.clone(),
            reported_watermark: self.reported_watermark,
            calls: self.calls.clone(),
        }))
    }
}

fn runtime(
    key: OrderedIdentityProviderKey,
    reported_key: OrderedIdentityProviderKey,
    reported_watermark: Option<CommitSeq>,
    reject_rebuild: bool,
    calls: Arc<ProviderCalls>,
) -> DatabaseRuntime {
    let registry = Arc::new(OrderedIdentityProviderRegistry::with_builtins().unwrap());
    registry
        .register(Arc::new(TestProvider {
            key,
            reported_key,
            reported_watermark,
            reject_rebuild,
            calls,
        }))
        .unwrap();
    DatabaseRuntime::default()
        .with_ordered_identity_registry(registry)
        .unwrap()
}

fn resource(id: &str) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Resource {
            iri: format!("urn:ordered-provider:{id}"),
            types: vec!["ordered-provider".into()],
            scope: "test".into(),
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

#[test]
fn injected_provider_builds_updates_streams_and_reports_its_identity() {
    let directory = tempfile::tempdir().unwrap();
    let key = OrderedIdentityProviderKey::parse("test.ordered.alias@7").unwrap();
    let calls = Arc::new(ProviderCalls::default());
    let runtime = runtime(key.clone(), key.clone(), None, false, calls.clone());
    let mut config = DatabaseConfig::new(directory.path());
    config.ordered_identity_provider = key.clone();
    let db = Database::open_with_runtime(config, runtime).unwrap();
    assert_eq!(calls.rebuilds.load(Ordering::Relaxed), 1);
    db.upsert_resource("tenant-a", "ordered-provider-write", &resource("a"))
        .unwrap();
    assert_eq!(calls.applies.load(Ordering::Relaxed), 1);

    let response = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(QueryRequest {
                    cypher: "MATCH (r:Resource) RETURN r.id LIMIT 1".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 1,
                    max_scan_rows: 10,
                    max_join_build_rows: 10,
                    max_path_frontier: 10,
                    max_expanded_edges: 10,
                    max_sort_rows: 10,
                    deadline_ms: 10_000,
                    consistency: "strict".into(),
                }),
                continuation: None,
                page_rows: Some(1),
                execution: Some(QueryPageExecution::Streaming),
            },
        )
        .unwrap();
    assert!(response.complete);
    assert_eq!(response.rows.len(), 1);
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.ordered_identity_provider_id, key.id().as_str());
    assert_eq!(metrics.ordered_identity_provider_version, 7);
    assert!(metrics.ordered_identity_available);
    assert!(!metrics.ordered_relationship_target_available);
    assert_eq!(
        metrics.ordered_relationship_target_startup_degradations_total,
        1
    );
}

#[test]
fn retryable_rebuild_degradation_uses_the_selected_provider_empty_path() {
    let directory = tempfile::tempdir().unwrap();
    let key = OrderedIdentityProviderKey::parse("test.ordered.degraded@3").unwrap();
    let calls = Arc::new(ProviderCalls::default());
    let runtime = runtime(key.clone(), key.clone(), None, false, calls.clone());
    let mut config = DatabaseConfig::new(directory.path());
    config.ordered_identity_provider = key.clone();
    let db = Database::open_with_runtime(config.clone(), runtime.clone()).unwrap();
    db.upsert_resource(
        "tenant-a",
        "ordered-provider-write",
        &resource("large-resource"),
    )
    .unwrap();
    db.checkpoint().unwrap();
    drop(db);

    config.resources.ordered_identity_memory_hard_bytes = 1;
    let degraded = Database::open_with_runtime(config, runtime).unwrap();
    let metrics = degraded.metrics().unwrap();
    assert!(!metrics.ordered_identity_available);
    assert_eq!(metrics.ordered_identity_provider_id, key.id().as_str());
    assert_eq!(metrics.ordered_identity_provider_version, 3);
    assert_eq!(metrics.ordered_identity_startup_degradations_total, 1);
    assert_eq!(calls.empty.load(Ordering::Relaxed), 1);
}

#[test]
fn unknown_provider_fails_before_the_database_directory_is_created() {
    let parent = tempfile::tempdir().unwrap();
    let database_path = parent.path().join("unknown-provider");
    let mut config = DatabaseConfig::new(&database_path);
    config.ordered_identity_provider =
        OrderedIdentityProviderKey::parse("missing.ordered@1").unwrap();
    let error = Database::open(config).unwrap_err();
    assert!(
        matches!(error, Error::InvalidInput(message) if message.contains("ORDERED_IDENTITY_PROVIDER_UNAVAILABLE"))
    );
    assert!(!database_path.exists());
}

#[test]
fn empty_injected_registry_is_rejected() {
    let error = DatabaseRuntime::default()
        .with_ordered_identity_registry(Arc::new(OrderedIdentityProviderRegistry::default()))
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput(message) if message.contains("must not be empty")));
}

#[test]
fn provider_reported_identity_mismatch_fails_closed() {
    let directory = tempfile::tempdir().unwrap();
    let selected = OrderedIdentityProviderKey::parse("test.ordered.selected@1").unwrap();
    let reported = OrderedIdentityProviderKey::parse("test.ordered.reported@1").unwrap();
    let runtime = runtime(
        selected.clone(),
        reported,
        None,
        false,
        Arc::new(ProviderCalls::default()),
    );
    let mut config = DatabaseConfig::new(directory.path());
    config.ordered_identity_provider = selected;
    let error = Database::open_with_runtime(config, runtime).unwrap_err();
    assert!(
        matches!(error, Error::Conflict(message) if message.contains("ORDERED_IDENTITY_PROVIDER_CONTRACT"))
    );
}

#[test]
fn provider_rebuild_and_empty_watermark_mismatches_fail_closed() {
    for (name, reject_rebuild) in [("rebuild", false), ("empty", true)] {
        let directory = tempfile::tempdir().unwrap();
        let selected =
            OrderedIdentityProviderKey::parse(&format!("test.ordered.{name}@1")).unwrap();
        let runtime = runtime(
            selected.clone(),
            selected.clone(),
            Some(CommitSeq(99)),
            reject_rebuild,
            Arc::new(ProviderCalls::default()),
        );
        let mut config = DatabaseConfig::new(directory.path());
        config.ordered_identity_provider = selected;
        let error = Database::open_with_runtime(config, runtime).unwrap_err();
        assert!(
            matches!(error, Error::Conflict(message) if message.contains("ORDERED_IDENTITY_PROVIDER_CONTRACT")),
            "{name}"
        );
    }
}
