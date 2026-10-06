//! Admission-only bundles: these bytes are never executed as an ONNX model.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use cognivium_index_api::sparse::SparseEmbeddingLimits;
use cognivium_learned_sparse_model::{
    MANIFEST_FILE, MODEL_BUNDLE_SCHEMA_VERSION, ModelBundleFile, ModelFileRole, OnnxSparseContract,
    SparseModelBundleManifest,
};

use super::*;

const IDENTITY_MISMATCH: &str = "learned-sparse bundle identity does not match provider config";

#[derive(Clone, Copy)]
enum Drift {
    TokenLimit,
    AuxiliaryConfig,
}

fn bundle(root: &Path) -> SparseModelBundleManifest {
    fs::create_dir(root).unwrap();
    let members = [
        (ModelFileRole::Model, "model.onnx", b"model".as_slice()),
        (ModelFileRole::Tokenizer, "tokenizer.json", b"tokenizer"),
        (ModelFileRole::Vocabulary, "vocab.txt", b"vocabulary"),
        (ModelFileRole::ModelConfig, "config.json", b"{}"),
        (
            ModelFileRole::TokenizerConfig,
            "tokenizer_config.json",
            b"{}",
        ),
        (ModelFileRole::SpecialTokens, "special_tokens.json", b"{}"),
    ];
    let files = members
        .into_iter()
        .map(|(role, name, bytes)| {
            fs::write(root.join(name), bytes).unwrap();
            ModelBundleFile {
                role,
                name: name.into(),
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
            }
        })
        .collect();
    let provider: PagedSparseConfig = serde_json::from_slice(&valid_provider_config()).unwrap();
    let manifest = SparseModelBundleManifest {
        schema_version: MODEL_BUNDLE_SCHEMA_VERSION,
        identity: provider.model,
        inference_limits: SparseEmbeddingLimits {
            maximum_input_bytes: 4096,
            maximum_tokens: 128,
            maximum_batch_size: 8,
            maximum_non_zero: 2048,
        },
        onnx: OnnxSparseContract {
            input_ids: "input_ids".into(),
            attention_mask: "attention_mask".into(),
            token_type_ids: Some("token_type_ids".into()),
            output: "logits".into(),
            output_rank: 3,
            minimum_opset: 14,
            maximum_opset: 18,
        },
        files,
    }
    .with_pipeline_digest(ModelBundleLimits::default())
    .unwrap();
    write_manifest(root, &manifest);
    manifest
}

fn write_manifest(root: &Path, manifest: &SparseModelBundleManifest) {
    fs::write(
        root.join(MANIFEST_FILE),
        serde_json::to_vec(manifest).unwrap(),
    )
    .unwrap();
}

fn configured(root: &Path, identity: SparseModelIdentity) -> LearnedSparseRuntimeConfig {
    let mut config = valid_config(root.to_owned());
    let mut provider: PagedSparseConfig = serde_json::from_slice(&config.provider_config).unwrap();
    provider.model = identity;
    config.provider_config = serde_json::to_vec(&provider).unwrap();
    config.onnx_runtime.library_path = root.join("missing-native-library.so");
    config.validate(&ResourceGovernorConfig::default()).unwrap();
    config
}

fn rebind(root: &Path, mut manifest: SparseModelBundleManifest, drift: Drift) {
    let previous = manifest.identity.clone();
    match drift {
        Drift::TokenLimit => manifest.inference_limits.maximum_tokens += 1,
        Drift::AuxiliaryConfig => {
            let member = manifest
                .files
                .iter_mut()
                .find(|file| file.role == ModelFileRole::TokenizerConfig)
                .unwrap();
            let bytes = b"{\"do_lower_case\":true}";
            fs::write(root.join(&member.name), bytes).unwrap();
            member.bytes = bytes.len() as u64;
            member.digest = Digest::blake3(bytes);
        }
    }
    let manifest = manifest
        .with_pipeline_digest(ModelBundleLimits::default())
        .unwrap();
    assert_ne!(previous.pipeline_digest, manifest.identity.pipeline_digest);
    let mut without_pipeline_change = manifest.identity.clone();
    without_pipeline_change.pipeline_digest = previous.pipeline_digest.clone();
    assert_eq!(without_pipeline_change, previous);
    write_manifest(root, &manifest);
}

// Local, bounded fixtures only; record empty directories as well as file bytes.
fn tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut pending = vec![root.to_owned()];
    let mut found = BTreeMap::new();
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            assert!(!kind.is_symlink());
            let bytes = if kind.is_dir() {
                pending.push(path.clone());
                None
            } else {
                assert!(kind.is_file());
                Some(fs::read(&path).unwrap())
            };
            found.insert(path.strip_prefix(root).unwrap().to_owned(), bytes);
        }
    }
    found
}

#[test]
fn rebound_pipeline_drift_precedes_native_load_and_releases_memory() {
    for drift in [Drift::TokenLimit, Drift::AuxiliaryConfig] {
        let root = tempfile::tempdir().unwrap();
        let bundle_root = root.path().join("model");
        let manifest = bundle(&bundle_root);
        let config = configured(&bundle_root, manifest.identity.clone());
        rebind(&bundle_root, manifest, drift);
        let before = tree(&bundle_root);
        let governor = ResourceGovernor::new(ResourceGovernorConfig::default()).unwrap();
        let error = LearnedSparseRuntime::open_optional(Some(&config), &governor).unwrap_err();
        assert!(matches!(error, Error::InvalidInput(ref message) if message == IDENTITY_MISMATCH));
        assert_eq!(governor.retained_memory().usage().used, 0);
        assert_eq!(tree(&bundle_root), before);
    }
}

#[test]
fn database_rejects_pipeline_drift_without_publishing_or_rewriting_authority() {
    for existing in [false, true] {
        for drift in [Drift::TokenLimit, Drift::AuxiliaryConfig] {
            let root = tempfile::tempdir().unwrap();
            let database_root = root.path().join("database");
            let before = if existing {
                let database = Database::open(DatabaseConfig::new(&database_root)).unwrap();
                let request = serde_json::from_value(serde_json::json!({
                    "id": "pipeline-authority",
                    "payload": {"kind": "resource", "iri": "urn:pipeline", "scope": "test"},
                    "attributes": {"text": "unchanged"}
                }))
                .unwrap();
                database
                    .upsert_resource("tenant", "seed", &request)
                    .unwrap();
                drop(database);
                tree(&database_root)
            } else {
                BTreeMap::new()
            };
            let bundle_root = root.path().join("model");
            let manifest = bundle(&bundle_root);
            let runtime = configured(&bundle_root, manifest.identity.clone());
            rebind(&bundle_root, manifest, drift);
            let mut config = DatabaseConfig::new(&database_root);
            config.learned_sparse = Some(runtime);
            let error = Database::open(config).err().unwrap();
            assert!(
                matches!(error, Error::InvalidInput(ref message) if message == IDENTITY_MISMATCH)
            );
            assert_eq!(tree(&database_root), before);
            if existing {
                let database = Database::open(DatabaseConfig::new(&database_root)).unwrap();
                assert_eq!(database.verify().unwrap().commit_seq, 1);
                assert_eq!(
                    database
                        .resource("tenant", "pipeline-authority", None)
                        .unwrap()
                        .version,
                    1
                );
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn matching_pipeline_reaches_native_library_admission() {
    const CHILD: &str = "COGNIVIUM_PIPELINE_PRIVACY_CHILD";
    const TEST: &str = "engine::learned_sparse::tests::pipeline_identity::matching_pipeline_reaches_native_library_admission";
    let case = match std::env::var(CHILD) {
        Ok(case) => case,
        Err(std::env::VarError::NotPresent) => {
            for case in ["privacy", "native_io"] {
                let mut child = std::process::Command::new(std::env::current_exe().unwrap());
                child
                    .args(["--exact", TEST, "--nocapture"])
                    .env(CHILD, case);
                if case == "native_io" {
                    child.env("ORT_DISABLE_TELEMETRY", "1");
                } else {
                    child.env_remove("ORT_DISABLE_TELEMETRY");
                }
                let output = child.output().unwrap();
                assert!(
                    output.status.success(),
                    "pipeline admission child {case} failed: {}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }
        Err(error) => panic!("invalid pipeline admission child marker: {error}"),
    };
    let expected = match case.as_str() {
        "privacy" => "SPARSE_NATIVE_PRIVACY",
        "native_io" => "SPARSE_RUNTIME_IO",
        _ => panic!("invalid pipeline admission child case"),
    };
    let root = tempfile::tempdir().unwrap();
    let bundle_root = root.path().join("model");
    let manifest = bundle(&bundle_root);
    let config = configured(&bundle_root, manifest.identity);
    let governor = ResourceGovernor::new(ResourceGovernorConfig::default()).unwrap();
    let error = LearnedSparseRuntime::open_optional(Some(&config), &governor).unwrap_err();
    assert!(matches!(error, Error::InvalidInput(ref message) if message.contains(expected)));
    assert_eq!(governor.retained_memory().usage().used, 0);
}
