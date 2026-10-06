use super::*;

#[test]
fn impossible_posting_envelope_is_rejected_by_static_runtime_validation() {
    let example: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../examples/config/learned-sparse.json"
    ))
    .unwrap();
    let mut runtime: LearnedSparseRuntimeConfig =
        serde_json::from_value(example["runtime"].clone()).unwrap();
    let resources = ResourceGovernorConfig::default();
    let mut provider = runtime.validate(&resources).unwrap();
    assert!(provider.minimum_query_memory_bytes().unwrap() <= runtime.query_memory_hard_bytes);
    provider.query.postings.maximum_extent_bytes = 256 * 1024 * 1024;
    provider.query.postings.maximum_pages = 16_384;
    provider.query.postings.maximum_postings = 10_000_000;
    runtime.provider_config = serde_json::to_vec(&provider).unwrap();
    let error = runtime.validate(&resources).unwrap_err();
    assert!(error.to_string().contains("minimum posting read plan"));
}

#[test]
fn public_value_order_and_whitespace_use_the_same_typed_provider_identity() {
    let canonical = valid_provider_config();
    let value: serde_json::Value = serde_json::from_slice(&canonical).unwrap();
    let reordered = serde_json::to_vec(&value).unwrap();
    assert_ne!(
        canonical, reordered,
        "fixture must reproduce public API key reordering"
    );
    let provider = PagedSparseIndexProvider::new(
        ProviderId::parse(INDEX_PROVIDER_ID).unwrap(),
        PagedSparseResources::new(SharedMemoryBudget::new(512 * 1024 * 1024)),
    );
    let expected = Digest::blake3(&canonical);
    for bytes in [
        &canonical,
        &reordered,
        &serde_json::to_vec_pretty(&value).unwrap(),
    ] {
        require_provider_config_identity(&provider, &expected, bytes).unwrap();
    }
    for change in ["model", "limit", "unknown"] {
        let mut altered = value.clone();
        match change {
            "model" => altered["model"]["revision"] = "different-model".into(),
            "limit" => altered["open_deadline_millis"] = 123.into(),
            _ => altered["unexpected"] = true.into(),
        }
        assert!(
            require_provider_config_identity(
                &provider,
                &expected,
                &serde_json::to_vec(&altered).unwrap()
            )
            .is_err()
        );
    }
    let mut duplicated = String::from_utf8(reordered).unwrap();
    duplicated.insert_str(1, "\"open_deadline_millis\":123,");
    assert!(require_provider_config_identity(&provider, &expected, duplicated.as_bytes()).is_err());
}
