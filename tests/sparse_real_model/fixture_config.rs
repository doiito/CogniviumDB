use std::collections::BTreeMap;
use std::path::Path;

use cogniviumdb::DatabaseConfig;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::engine::LearnedSparseRuntimeConfig;
use cogniviumdb::model::{
    EvidenceInput, ObservationInput, RetrievalMode, RetrievalRequest, TypedValue,
};

use super::assets::Fixture;

pub const PARENT_MEMORY_BYTES: usize = 8 * 1024 * 1024 * 1024;

pub fn configured(path: &Path, fixture: &Fixture) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path);
    // Explicit functional-fixture policy, not a measured deployment RSS recommendation.
    config.resources.retained_memory_hard_bytes = PARENT_MEMORY_BYTES;
    let example: serde_json::Value =
        serde_json::from_str(include_str!("../../examples/config/learned-sparse.json")).unwrap();
    let mut runtime: LearnedSparseRuntimeConfig =
        serde_json::from_value(example["runtime"].clone()).unwrap();
    runtime.bundle_root = fixture.bundle_root.clone();
    runtime.onnx_runtime.library_path = fixture.native_library.clone();
    runtime.onnx_runtime.library_digest = fixture.native_digest.clone();
    let mut provider: cognivium_index_sparse_paged::PagedSparseConfig =
        serde_json::from_slice(&runtime.provider_config).unwrap();
    provider.model = fixture.manifest.identity.clone();
    runtime.provider_config = serde_json::to_vec(&provider).unwrap();
    let document = LearnedSparseConfigDocument::new(runtime, &config.resources).unwrap();
    // Exercise the production JSON bridge and canonical identity, not only a Rust struct.
    let reopened =
        LearnedSparseConfigDocument::parse(document.canonical_json(), &config.resources).unwrap();
    assert_eq!(document.digest(), reopened.digest());
    config.learned_sparse = Some(reopened.runtime().clone());
    config
}

pub fn input(subject: &str, text: &str) -> ObservationInput {
    ObservationInput {
        subject: subject.into(),
        predicate: "describes".into(),
        object: TypedValue::String(text.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:real-sparse:{subject}"),
            content_hash: cognivium_common::Digest::blake3(text.as_bytes()).value,
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: text.into(),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

pub fn request() -> RetrievalRequest {
    RetrievalRequest {
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: "car".into(),
        query_vector: Vec::new(),
        max_hops: 0,
        max_candidates: 20,
        max_evidence: 20,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
        ..RetrievalRequest::default()
    }
}
