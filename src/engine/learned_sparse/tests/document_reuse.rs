use super::*;
use crate::config::LearnedSparseConfigDocument;

#[test]
fn omitted_reuse_is_disabled_and_canonical_digest_binds_enabled_policy() {
    let resources = ResourceGovernorConfig::default();
    let mut runtime = valid_config(PathBuf::from("/models/not-opened"));
    let mut json = serde_json::to_value(&runtime).unwrap();
    json.as_object_mut().unwrap().remove("document_reuse");
    let parsed: LearnedSparseRuntimeConfig = serde_json::from_value(json).unwrap();
    assert_eq!(parsed, runtime);
    let disabled = LearnedSparseConfigDocument::new(parsed, &resources).unwrap();
    runtime.document_reuse = DocumentReuseConfig {
        maximum_entries: 4_096,
        memory_hard_bytes: 64 * 1024 * 1024,
    };
    let enabled = LearnedSparseConfigDocument::new(runtime, &resources).unwrap();
    assert_ne!(enabled.digest(), disabled.digest());
    assert_eq!(
        enabled.runtime().provider_config,
        disabled.runtime().provider_config
    );
    let roundtrip =
        LearnedSparseConfigDocument::parse(enabled.canonical_json(), &resources).unwrap();
    assert_eq!(roundtrip.digest(), enabled.digest());
    assert_eq!(
        roundtrip.runtime().document_reuse,
        enabled.runtime().document_reuse
    );
}

#[test]
fn invalid_reuse_limits_are_rejected_before_database_side_effects() {
    let root = tempfile::tempdir().unwrap();
    for (index, limits) in [
        DocumentReuseConfig {
            maximum_entries: 1,
            memory_hard_bytes: 0,
        },
        DocumentReuseConfig {
            maximum_entries: 0,
            memory_hard_bytes: 1,
        },
        DocumentReuseConfig {
            maximum_entries: 1,
            memory_hard_bytes: u64::MAX,
        },
        DocumentReuseConfig {
            maximum_entries: 1,
            memory_hard_bytes: 5 * 1024 * 1024 * 1024,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let path = root.path().join(format!("rejected-{index}"));
        let mut config = DatabaseConfig::new(&path);
        let mut runtime = valid_config(root.path().join("missing-model"));
        runtime.document_reuse = limits;
        config.learned_sparse = Some(runtime);
        assert!(Database::open(config).is_err());
        assert!(!path.exists());
    }
}
