use super::*;

fn entry2(tenant: &str, policy: u64, security: u64, policy_byte: u8, security_byte: u8) -> Value {
    let mut value = entry(tenant, policy, policy_byte);
    value["security_generation"] = json!(security);
    value["security_digest"] = json!(
        blake3::Hash::from_bytes([security_byte; 32])
            .to_hex()
            .to_string()
    );
    value
}
fn manifest2(generation: u64, floors: Vec<Value>) -> Value {
    let mut value = manifest(generation, floors);
    value["schema_version"] = json!(2);
    value
}
fn catalog(value: Value) -> manifest::Catalog {
    compile(value.to_string().as_bytes()).unwrap()
}

#[test]
fn closed_v2_schema_requires_both_nonzero_security_fields_and_exact_caps() {
    let good = manifest2(1, vec![entry2("tenant-a", 4, 2, 1, 2)]);
    for field in ["security_generation", "security_digest"] {
        let mut missing = good.clone();
        missing["floors"][0].as_object_mut().unwrap().remove(field);
        assert!(compile(missing.to_string().as_bytes()).is_err());
        let mut null = good.clone();
        null["floors"][0][field] = Value::Null;
        assert!(compile(null.to_string().as_bytes()).is_err());
    }
    for (field, value) in [
        ("security_generation", json!(0)),
        ("security_digest", json!("00".repeat(32))),
        ("security_digest", json!("AB".repeat(32))),
        ("security_digest", json!("a".repeat(63))),
        ("actor", json!("forged")),
    ] {
        let mut bad = good.clone();
        bad["floors"][0][field] = value;
        assert!(compile(bad.to_string().as_bytes()).is_err());
    }
    let mut bytes = good.to_string().into_bytes();
    bytes.resize(MAXIMUM_SOURCE_BYTES, b' ');
    assert!(compile(&bytes).is_ok());
    bytes.push(b' ');
    assert!(compile(&bytes).is_err());
    let mut max = manifest2(
        1,
        (0..MAXIMUM_TENANTS)
            .map(|i| entry2(&format!("t{i:04}"), 1, 1, 1, 2))
            .collect(),
    );
    assert!(max.to_string().len() < MAXIMUM_SOURCE_BYTES);
    assert!(compile(max.to_string().as_bytes()).is_ok());
    max["floors"]
        .as_array_mut()
        .unwrap()
        .push(entry2("extra", 1, 1, 1, 2));
    assert!(compile(max.to_string().as_bytes()).is_err());
}

#[test]
fn version_preflight_handles_escaped_keys_but_never_allows_duplicates_depth_or_cross_schema_fields()
{
    let good = manifest2(1, vec![entry2("tenant-a", 1, 1, 1, 2)]).to_string();
    let escaped = good.replace("schema_version", "schema_versio\\u006e");
    assert_eq!(
        compile(good.as_bytes()).unwrap().digest,
        compile(escaped.as_bytes()).unwrap().digest
    );
    let duplicate = good.replace(
        "\"schema_version\":2",
        "\"schema_version\":2,\"schema_versio\\u006e\":2",
    );
    assert!(compile(duplicate.as_bytes()).is_err());
    let duplicate_entry = good.replace(
        "\"security_generation\":1",
        "\"security_generation\":1,\"security_generatio\\u006e\":1",
    );
    assert!(compile(duplicate_entry.as_bytes()).is_err());
    let mut deep = serde_json::from_str::<Value>(&good).unwrap();
    deep["floors"][0]["security_digest"] = json!({"a":{"b":"c"}});
    assert!(compile(deep.to_string().as_bytes()).is_err());
    let mut cross = serde_json::from_str::<Value>(&good).unwrap();
    cross["schema_version"] = json!(1);
    assert!(compile(cross.to_string().as_bytes()).is_err());
}

#[test]
fn schema1_canonical_digest_is_unchanged_and_v2_sorting_is_semantic() {
    let expected = format!(
        "{{\"schema_version\":1,\"authority\":\"control-a\",\"catalog_generation\":1,\"floors\":[{{\"tenant\":\"tenant-a\",\"policy_generation\":1,\"policy_digest\":\"{}\"}}]}}",
        "01".repeat(32)
    );
    let legacy = catalog(manifest(1, vec![entry("tenant-a", 1, 1)]));
    assert_eq!(legacy.digest, *blake3::hash(expected.as_bytes()).as_bytes());
    assert!(legacy.entry("tenant-a").unwrap().security.is_none());
    let a = entry2("tenant-a", 1, 1, 1, 2);
    let b = entry2("tenant-b", 2, 3, 3, 4);
    let first = catalog(manifest2(2, vec![a.clone(), b.clone()]));
    let reverse = catalog(manifest2(2, vec![b, a]));
    assert_eq!(first.digest, reverse.digest);
}

#[test]
fn upgrade_security_only_advancement_and_no_downgrade_or_split_generation() {
    let legacy = catalog(manifest(1, vec![entry("tenant-a", 1, 1)]));
    let first = catalog(manifest2(2, vec![entry2("tenant-a", 1, 1, 1, 2)]));
    legacy.validate_successor(&first).unwrap();
    for candidate in [
        manifest(3, vec![entry("tenant-a", 2, 3)]),
        manifest2(3, vec![entry2("tenant-a", 1, 1, 1, 3)]),
        manifest2(3, vec![entry2("tenant-a", 2, 1, 3, 2)]),
        manifest2(3, vec![entry2("tenant-a", 2, 1, 3, 4)]),
        manifest2(3, vec![entry2("tenant-a", 1, 2, 1, 2)]),
    ] {
        assert_eq!(
            first.validate_successor(&catalog(candidate)),
            Err(FloorError::SuccessionRejected)
        );
    }
    let security_only = catalog(manifest2(3, vec![entry2("tenant-a", 1, 2, 1, 3)]));
    first.validate_successor(&security_only).unwrap();
    let rollback = catalog(manifest2(4, vec![entry2("tenant-a", 1, 1, 1, 2)]));
    assert_eq!(
        security_only.validate_successor(&rollback),
        Err(FloorError::SuccessionRejected)
    );
    let policy_next = catalog(manifest2(4, vec![entry2("tenant-a", 2, 3, 4, 5)]));
    security_only.validate_successor(&policy_next).unwrap();
}

#[test]
fn real_v2_source_failure_recovery_and_receipts_bind_the_security_state() {
    let (_temp, db, source) = fixture();
    let provider = open(&source, &db);
    let old = provider.current_floor("tenant-a", until()).unwrap();
    let doc = manifest2(2, vec![entry2("tenant-a", 1, 1, 1, 2)]);
    write(&source, doc.to_string().as_bytes());
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider.verify_current("tenant-a", &old, until()),
        Err(FloorError::Changed)
    );
    let current = provider.current_floor("tenant-a", until()).unwrap();
    assert_eq!(
        current.security,
        Some(SecurityStateFloor {
            generation: 1,
            digest: [2; 32]
        })
    );
    let mut changed = current;
    changed.security = None;
    assert_eq!(
        provider.verify_current("tenant-a", &changed, until()),
        Err(FloorError::Changed)
    );
    changed.security = Some(SecurityStateFloor {
        generation: 0,
        digest: [2; 32],
    });
    assert_eq!(changed.validate(), Err(FloorError::Unavailable));
    changed.security = Some(SecurityStateFloor {
        generation: 1,
        digest: [0; 32],
    });
    assert_eq!(changed.validate(), Err(FloorError::Unavailable));
    write(&source, b"{bad");
    assert!(provider.refresh(until()).is_err());
    assert!(
        provider
            .verify_current("tenant-a", &current, until())
            .is_err()
    );
    write(&source, doc.to_string().as_bytes());
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider.verify_current("tenant-a", &current, until()),
        Err(FloorError::Changed)
    );
    let recovered = provider.current_floor("tenant-a", until()).unwrap();
    write(
        &source,
        manifest2(3, vec![entry2("tenant-a", 1, 2, 1, 3)])
            .to_string()
            .as_bytes(),
    );
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider.verify_current("tenant-a", &recovered, until()),
        Err(FloorError::Changed)
    );
}
