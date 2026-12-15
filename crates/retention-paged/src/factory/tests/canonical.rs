use super::*;

#[test]
fn canonical_options_expand_defaults_and_hold_original_parent_fee() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    let provider = ProviderId::parse(PAGED_RETENTION_PROVIDER_ID).unwrap();
    let baseline = memory.usage().used;
    let minimal = registry
        .canonicalize_options(&provider, br#"{"version":1}"#, Deadline::unbounded())
        .unwrap();
    let explicit = serde_json::to_vec(&PagedRetentionOptions::default()).unwrap();
    for input in [explicit.as_slice(), br#"{"tree":{},"version":1,"data":{}}"#] {
        let value = registry
            .canonicalize_options(&provider, input, Deadline::unbounded())
            .unwrap();
        assert_eq!(value.as_bytes(), minimal.as_bytes());
    }
    assert_eq!(minimal.as_bytes(), explicit);
    assert!(memory.usage().used > baseline + minimal.as_bytes().len());
    let normalized = bind(&registry, minimal.as_bytes(), 7, 13).unwrap();
    let original = bind(&registry, br#"{"version":1}"#, 7, 13).unwrap();
    assert_eq!(normalized.descriptor(), original.descriptor());
    assert_eq!(normalized.provider_config(), original.provider_config());
    drop((original, normalized, registry));
    assert!(memory.usage().used > 0);
    drop(minimal);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn canonical_options_reject_bad_versions_duplicates_and_identity_injection() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    let provider = ProviderId::parse(PAGED_RETENTION_PROVIDER_ID).unwrap();
    let baseline = memory.usage().used;
    for input in [
        "{}",
        "null",
        "[]",
        r#"{"version":2}"#,
        r#"{"version":1,"version":1}"#,
        r#"{"version":1,"generation":4}"#,
        r#"{"version":1,"data":{"base_seq":13}}"#,
        r#"{"version":1,"data":{"maximum_records":1,"maximum_records":1}}"#,
    ] {
        assert!(
            registry
                .canonicalize_options(&provider, input.as_bytes(), Deadline::unbounded())
                .is_err(),
            "{input}"
        );
        assert_eq!(memory.usage().used, baseline);
    }
}
