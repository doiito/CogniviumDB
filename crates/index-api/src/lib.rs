#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_types::{
    CandidateSet, CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum QueryCapability {
    Exact,
    Range,
    Prefix,
    FullText,
    Phrase,
    VectorKnn,
    GraphExpand,
    Temporal,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConsistencyCapability {
    Synchronous,
    DeltaAware,
    EventuallyConsistent,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FullTextMode {
    Any,
    All,
    Phrase,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilitySet {
    pub queries: BTreeSet<QueryCapability>,
    pub consistency: ConsistencyCapability,
    pub supports_pre_filter: bool,
    pub supports_delete: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct FormatVersion {
    pub major: u16,
    pub minor: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexDescriptor {
    pub id: IndexId,
    pub provider: ProviderId,
    pub domain: Domain,
    pub capabilities: CapabilitySet,
    pub format: FormatVersion,
    pub generation: Generation,
    pub config_digest: Digest,
}

pub fn descriptor_digest(descriptor: &IndexDescriptor) -> Result<Digest> {
    serde_json::to_vec(descriptor)
        .map(|bytes| Digest::blake3(&bytes))
        .map_err(|value| StableError::new("INDEX_DESCRIPTOR_FORMAT", value.to_string()))
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexWatermark {
    pub base_seq: CommitSeq,
    pub delta_seq: CommitSeq,
    pub schema_generation: Generation,
    pub policy_generation: Generation,
}

#[derive(Debug, Clone)]
pub enum IndexQuery {
    Exact {
        tenant: TenantId,
        field: String,
        value: String,
        snapshot: CommitSeq,
    },
    Range {
        tenant: TenantId,
        field: String,
        lower: Option<String>,
        upper: Option<String>,
        include_lower: bool,
        include_upper: bool,
        limit: usize,
        snapshot: CommitSeq,
    },
    Prefix {
        tenant: TenantId,
        field: String,
        prefix: String,
        limit: usize,
        snapshot: CommitSeq,
    },
    Temporal {
        tenant: TenantId,
        valid_at: i64,
        limit: usize,
        snapshot: CommitSeq,
    },
    FullText {
        tenant: TenantId,
        terms: Vec<String>,
        mode: FullTextMode,
        limit: usize,
        snapshot: CommitSeq,
    },
    VectorKnn {
        tenant: TenantId,
        vector: Vec<f32>,
        limit: usize,
        snapshot: CommitSeq,
    },
    GraphExpand {
        tenant: TenantId,
        seeds: Vec<ResourceId>,
        max_hops: u8,
        limit: usize,
        snapshot: CommitSeq,
    },
}

#[derive(Debug, Clone)]
pub struct IndexDelta {
    pub commit_seq: CommitSeq,
    pub tenant: TenantId,
    pub resource_id: ResourceId,
    pub operation: DeltaOperation,
    pub fields: BTreeMap<String, String>,
    pub text: Option<String>,
    pub vector: Option<Vec<f32>>,
    pub links: Vec<ResourceId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaOperation {
    Upsert,
    Delete,
    Noop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexStatistics {
    pub entries: u64,
    pub bytes: u64,
    pub watermark: IndexWatermark,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArtifactKey {
    pub index_id: IndexId,
    pub generation: Generation,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactFile {
    pub bytes: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactManifestSeed {
    pub format: FormatVersion,
    pub key: ArtifactKey,
    pub provider: ProviderId,
    pub descriptor_digest: Digest,
    pub config_digest: Digest,
    pub watermark: IndexWatermark,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactManifestBody {
    pub seed: ArtifactManifestSeed,
    pub files: BTreeMap<String, ArtifactFile>,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactManifest {
    pub body: ArtifactManifestBody,
    pub manifest_digest: Digest,
}

#[derive(Debug, Clone)]
pub struct ArtifactSnapshot {
    pub manifest: ArtifactManifest,
    pub files: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnalyzerLimits {
    pub max_input_bytes: u64,
    pub max_tokens: u32,
    pub max_term_bytes: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AnalyzedToken {
    pub term: String,
    pub position: u32,
    pub start_offset: u32,
    pub end_offset: u32,
}

pub trait Analyzer: Send + Sync + std::fmt::Debug {
    fn analyzer_id(&self) -> ProviderId;
    fn version(&self) -> FormatVersion;
    fn config_digest(&self) -> Digest;
    fn analyze(&self, text: &str) -> Result<Vec<AnalyzedToken>>;
}

#[derive(Default)]
pub struct AnalyzerRegistry {
    analyzers: RwLock<BTreeMap<ProviderId, Arc<dyn Analyzer>>>,
}

impl std::fmt::Debug for AnalyzerRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.analyzers.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("AnalyzerRegistry")
            .field("analyzer_count", &count)
            .finish()
    }
}

impl AnalyzerRegistry {
    pub fn register(&self, analyzer: Arc<dyn Analyzer>) -> Result<()> {
        let id = analyzer.analyzer_id();
        let mut analyzers = self
            .analyzers
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "analyzer registry lock poisoned"))?;
        if analyzers.insert(id.clone(), analyzer).is_some() {
            return Err(StableError::new(
                "DUPLICATE_ANALYZER",
                format!("analyzer {} is already registered", id.as_str()),
            ));
        }
        Ok(())
    }

    pub fn analyzer(&self, id: &ProviderId) -> Result<Arc<dyn Analyzer>> {
        self.analyzers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "analyzer registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("ANALYZER_UNAVAILABLE", id.as_str()))
    }
}

pub trait ArtifactStore: Send + Sync + std::fmt::Debug {
    fn publish(
        &self,
        seed: ArtifactManifestSeed,
        files: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest>;

    fn open(&self, key: &ArtifactKey, expected_manifest: &Digest) -> Result<ArtifactSnapshot>;

    fn quarantine(&self, key: &ArtifactKey, reason: &str) -> Result<()>;
}

pub trait Index: Send + Sync + std::fmt::Debug {
    fn descriptor(&self) -> &IndexDescriptor;
    fn watermark(&self) -> IndexWatermark;
    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet>;
    fn statistics(&self) -> Result<IndexStatistics>;
    fn verify(&self) -> Result<()>;
}

pub trait MutableIndex: Index {
    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark>;
    fn flush(&self) -> Result<IndexWatermark>;
}

pub trait IndexBuilder: Send {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()>;
    fn finish(self: Box<Self>) -> Result<IndexBuildOutput>;
}

#[derive(Debug)]
pub struct IndexBuildOutput {
    pub index: Box<dyn MutableIndex>,
    pub artifact_files: BTreeMap<String, Vec<u8>>,
}

pub trait IndexProvider: Send + Sync {
    fn provider_id(&self) -> ProviderId;
    fn capabilities(&self) -> CapabilitySet;
    fn validate(&self, config: &[u8]) -> Result<Digest>;
    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>>;

    fn open(
        &self,
        _descriptor: IndexDescriptor,
        _normalized_config: &[u8],
        _artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        Err(StableError::new(
            "UNSUPPORTED_PERSISTENCE",
            "provider does not support persistent artifacts",
        ))
    }
}

#[derive(Default)]
pub struct IndexRegistry {
    providers: RwLock<BTreeMap<ProviderId, Arc<dyn IndexProvider>>>,
}

impl std::fmt::Debug for IndexRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.providers.read().map_or(0, |providers| providers.len());
        formatter
            .debug_struct("IndexRegistry")
            .field("provider_count", &count)
            .finish()
    }
}

impl IndexRegistry {
    pub fn register(&self, provider: Arc<dyn IndexProvider>) -> Result<()> {
        let id = provider.provider_id();
        let mut providers = self
            .providers
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "index registry lock poisoned"))?;
        if providers.insert(id.clone(), provider).is_some() {
            return Err(StableError::new(
                "DUPLICATE_PROVIDER",
                format!("provider {} is already registered", id.as_str()),
            ));
        }
        Ok(())
    }

    pub fn provider(&self, id: &ProviderId) -> Result<Arc<dyn IndexProvider>> {
        self.providers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "index registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("PROVIDER_UNAVAILABLE", id.as_str()))
    }

    pub fn provider_ids(&self) -> Result<Vec<ProviderId>> {
        Ok(self
            .providers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "index registry lock poisoned"))?
            .keys()
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct StubAnalyzer(ProviderId);

    impl Analyzer for StubAnalyzer {
        fn analyzer_id(&self) -> ProviderId {
            self.0.clone()
        }

        fn version(&self) -> FormatVersion {
            FormatVersion { major: 1, minor: 0 }
        }

        fn config_digest(&self) -> Digest {
            Digest::blake3(b"stub")
        }

        fn analyze(&self, _text: &str) -> Result<Vec<AnalyzedToken>> {
            Ok(Vec::new())
        }
    }

    struct StubProvider(ProviderId);
    impl IndexProvider for StubProvider {
        fn provider_id(&self) -> ProviderId {
            self.0.clone()
        }
        fn capabilities(&self) -> CapabilitySet {
            CapabilitySet {
                queries: BTreeSet::new(),
                consistency: ConsistencyCapability::Synchronous,
                supports_pre_filter: false,
                supports_delete: false,
            }
        }
        fn validate(&self, config: &[u8]) -> Result<Digest> {
            Ok(Digest::blake3(config))
        }
        fn create(
            &self,
            _descriptor: IndexDescriptor,
            _normalized_config: &[u8],
        ) -> Result<Box<dyn IndexBuilder>> {
            Err(StableError::new("NOT_IMPLEMENTED", "stub"))
        }
    }

    #[test]
    fn registry_rejects_duplicate_provider_ids() {
        let registry = IndexRegistry::default();
        let id = ProviderId::parse("test.provider").unwrap();
        registry
            .register(Arc::new(StubProvider(id.clone())))
            .unwrap();
        assert!(registry.register(Arc::new(StubProvider(id))).is_err());
    }

    #[test]
    fn analyzer_registry_rejects_duplicate_ids_and_missing_lookup() {
        let registry = AnalyzerRegistry::default();
        let id = ProviderId::parse("test.analyzer").unwrap();
        registry
            .register(Arc::new(StubAnalyzer(id.clone())))
            .unwrap();
        assert_eq!(registry.analyzer(&id).unwrap().analyzer_id(), id);
        assert_eq!(
            registry
                .register(Arc::new(StubAnalyzer(id)))
                .unwrap_err()
                .code,
            "DUPLICATE_ANALYZER"
        );
        assert_eq!(
            registry
                .analyzer(&ProviderId::parse("missing").unwrap())
                .unwrap_err()
                .code,
            "ANALYZER_UNAVAILABLE"
        );
    }
}
