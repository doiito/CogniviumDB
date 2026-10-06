use std::fs;

use super::*;

const EXAMPLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/config/learned-sparse.json"
));

fn resources() -> ResourceGovernorConfig {
    ResourceGovernorConfig::default()
}

fn example() -> LearnedSparseConfigDocument {
    LearnedSparseConfigDocument::parse(EXAMPLE, &resources()).unwrap()
}

#[test]
fn example_roundtrips_typed_provider_and_caches_portable_identity() {
    let document = example();
    let config = document.runtime();
    let provider: cognivium_index_sparse_paged::PagedSparseConfig =
        serde_json::from_slice(&config.provider_config).unwrap();
    provider.validate().unwrap();
    assert_eq!(
        serde_json::to_vec(&provider).unwrap(),
        config.provider_config
    );
    let json: serde_json::Value = serde_json::from_slice(document.canonical_json()).unwrap();
    assert!(json["runtime"]["provider"].is_object());
    assert!(json["runtime"].get("provider_config").is_none());
    let reordered = serde_json::to_vec_pretty(&json).unwrap();
    let decoded = LearnedSparseConfigDocument::parse(&reordered, &resources()).unwrap();
    assert_eq!(decoded, document);
    let cloned = document.clone();
    assert!(Arc::ptr_eq(&cloned.0, &document.0));
    let mut oracle = DOMAIN.to_vec();
    oracle.extend_from_slice(document.canonical_json());
    assert_eq!(document.digest(), *blake3::hash(&oracle).as_bytes());
}

#[test]
fn each_runtime_field_and_pipeline_identity_change_is_bound() {
    let document = example();
    let original: serde_json::Value = serde_json::from_slice(document.canonical_json()).unwrap();
    for (key, value) in original["runtime"].as_object().unwrap() {
        if let Some(value) = value.as_u64() {
            let mut changed = original.clone();
            changed["runtime"][key] = (value + 1).into();
            let changed = LearnedSparseConfigDocument::parse(
                &serde_json::to_vec(&changed).unwrap(),
                &resources(),
            )
            .unwrap();
            assert_ne!(changed.digest(), document.digest(), "{key}");
        }
    }
    let mutations: &[fn(&mut serde_json::Value)] = &[
        |v| v["runtime"]["bundle_root"] = "/offline/other-model".into(),
        |v| v["runtime"]["bundle_limits"]["maximum_total_bytes"] = 6442450945_u64.into(),
        |v| v["runtime"]["onnx_runtime"]["library_path"] = "/offline/other-runtime.so".into(),
        |v| v["runtime"]["onnx_runtime"]["library_digest"]["value"] = "1".repeat(64).into(),
        |v| v["runtime"]["adapter"]["session_pool_size"] = 2.into(),
        |v| v["runtime"]["adapter"]["intra_threads"] = 2.into(),
        |v| v["runtime"]["provider"]["model"]["pipeline_digest"]["value"] = "2".repeat(64).into(),
        |v| v["runtime"]["provider"]["open_deadline_millis"] = 30001.into(),
    ];
    for mutate in mutations {
        let mut changed = original.clone();
        mutate(&mut changed);
        let changed = LearnedSparseConfigDocument::parse(
            &serde_json::to_vec(&changed).unwrap(),
            &resources(),
        )
        .unwrap();
        assert_ne!(changed.digest(), document.digest());
    }
}

#[test]
fn unknown_fields_are_rejected_at_every_nested_contract_without_echo() {
    let original: serde_json::Value = serde_json::from_slice(EXAMPLE).unwrap();
    for pointer in [
        "",
        "/runtime",
        "/runtime/bundle_limits",
        "/runtime/onnx_runtime",
        "/runtime/onnx_runtime/library_digest",
        "/runtime/adapter",
        "/runtime/provider",
        "/runtime/provider/model",
        "/runtime/provider/model/format",
        "/runtime/provider/model/model_digest",
        "/runtime/provider/model/tokenizer_digest",
        "/runtime/provider/model/vocabulary_digest",
        "/runtime/provider/model/pipeline_digest",
        "/runtime/provider/build",
        "/runtime/provider/build/postings",
        "/runtime/provider/build/postings/page",
        "/runtime/provider/build/postings/directory",
        "/runtime/provider/build/documents",
        "/runtime/provider/build/meta",
        "/runtime/provider/query",
        "/runtime/provider/query/postings",
        "/runtime/provider/delta",
        "/runtime/provider/external",
    ] {
        let mut changed = original.clone();
        changed
            .pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("private-customer-key".into(), "secret-value".into());
        let error = LearnedSparseConfigDocument::parse(
            &serde_json::to_vec(&changed).unwrap(),
            &resources(),
        )
        .unwrap_err();
        assert_eq!(error.code, "SPARSE_CONFIG_JSON", "{pointer}");
        assert!(!error.to_string().contains("private-customer"));
        assert!(!error.to_string().contains("secret-value"));
    }
}

#[test]
fn duplicate_fields_old_versions_missing_fields_and_wrong_types_are_rejected() {
    let document = example();
    let text = std::str::from_utf8(document.canonical_json()).unwrap();
    for (from, to) in [
        (
            "\"schema_version\":1",
            "\"schema_version\":1,\"schema_version\":1",
        ),
        (
            "\"algorithm\":\"blake3\"",
            "\"algorithm\":\"blake3\",\"algorithm\":\"blake3\"",
        ),
        ("\"major\":1", "\"major\":1,\"major\":1"),
        (
            "\"maximum_files\":16",
            "\"maximum_files\":16,\"maximum_files\":16",
        ),
        (
            "\"session_pool_size\":1",
            "\"session_pool_size\":1,\"session_pool_size\":1",
        ),
        ("\"schema_version\":1", "\"schema_version\":true"),
        ("\"schema_version\":1", "\"schema_version\":1.0"),
    ] {
        assert!(text.contains(from));
        let changed = text.replacen(from, to, 1);
        assert_eq!(
            LearnedSparseConfigDocument::parse(changed.as_bytes(), &resources())
                .unwrap_err()
                .code,
            "SPARSE_CONFIG_JSON"
        );
    }
    for version in [0, 2, 65535] {
        let mut value: serde_json::Value = serde_json::from_slice(EXAMPLE).unwrap();
        value["schema_version"] = version.into();
        assert_eq!(
            LearnedSparseConfigDocument::parse(&serde_json::to_vec(&value).unwrap(), &resources())
                .unwrap_err()
                .code,
            "SPARSE_CONFIG_VERSION"
        );
    }
    let mut missing: serde_json::Value = serde_json::from_slice(EXAMPLE).unwrap();
    missing["runtime"]
        .as_object_mut()
        .unwrap()
        .remove("adapter");
    assert!(
        LearnedSparseConfigDocument::parse(&serde_json::to_vec(&missing).unwrap(), &resources())
            .is_err()
    );
}

#[test]
fn limits_and_debug_are_redacted_and_no_model_path_is_opened() {
    let document = example();
    let mut runtime = document.runtime().clone();
    runtime.bundle_root = "/missing/private-customer-model".into();
    runtime.onnx_runtime.library_path = "/missing/private-customer-runtime".into();
    let configured = LearnedSparseConfigDocument::new(runtime.clone(), &resources()).unwrap();
    assert!(!format!("{configured:?}").contains("private-customer"));
    assert!(!format!("{runtime:?}").contains("private-customer"));
    runtime.provider_config = b"private-customer-json".to_vec();
    let error = LearnedSparseConfigDocument::new(runtime, &resources()).unwrap_err();
    assert_eq!(error.code, "SPARSE_CONFIG_INVALID");
    assert!(!error.to_string().contains("private-customer"));
    let mut small = resources();
    small.retained_memory_hard_bytes = 1;
    assert!(LearnedSparseConfigDocument::parse(EXAMPLE, &small).is_err());
    let mut padded = document.canonical_json().to_vec();
    padded.resize(MAX_LEARNED_SPARSE_CONFIG_BYTES, b' ');
    assert_eq!(
        LearnedSparseConfigDocument::parse(&padded, &resources()).unwrap(),
        document
    );
    padded.push(b' ');
    assert_eq!(
        LearnedSparseConfigDocument::parse(&padded, &resources())
            .unwrap_err()
            .code,
        "SPARSE_CONFIG_LIMIT"
    );
}

#[test]
fn relocating_configuration_file_preserves_runtime_identity() {
    let root = tempfile::tempdir().unwrap();
    let first = root.path().join("first.json");
    let second = root.path().join("second.json");
    fs::write(&first, EXAMPLE).unwrap();
    let loaded = LearnedSparseConfigDocument::load(&first, &resources()).unwrap();
    fs::rename(first, &second).unwrap();
    assert_eq!(
        LearnedSparseConfigDocument::load(&second, &resources()).unwrap(),
        loaded
    );
}
