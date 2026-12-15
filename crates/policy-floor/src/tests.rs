use super::*;
mod v2;
use cognivium_common::SharedMemoryBudget;
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};

pub(crate) fn until() -> Instant {
    Instant::now() + Duration::from_secs(30)
}
fn budget() -> SharedMemoryBudget {
    SharedMemoryBudget::new(128 * 1024 * 1024)
}
fn entry(tenant: &str, generation: u64, byte: u8) -> Value {
    json!({"tenant":tenant,"policy_generation":generation,"policy_digest":blake3::Hash::from_bytes([byte;32]).to_hex().to_string()})
}
fn manifest(generation: u64, floors: Vec<Value>) -> Value {
    json!({"schema_version":1,"authority":"control-a","catalog_generation":generation,"floors":floors})
}
fn write(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
}
fn compile(bytes: &[u8]) -> Result<manifest::Catalog, FloorError> {
    let memory = budget();
    let _transient = memory.reserve(manifest::TRANSIENT_BYTES).unwrap();
    manifest::Catalog::compile(bytes, "control-a", &memory)
}
pub(crate) fn fixture() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().join("db");
    fs::create_dir(&db).unwrap();
    let source = temp.path().join("floor.json");
    write(
        &source,
        manifest(1, vec![entry("tenant-a", 1, 1)])
            .to_string()
            .as_bytes(),
    );
    (temp, db, source)
}
pub(crate) fn open(source: &Path, db: &Path) -> PrivateFilePolicyFloors {
    PrivateFilePolicyFloors::open(
        source,
        db,
        "control-a",
        budget(),
        MAXIMUM_FRESHNESS,
        until(),
    )
    .unwrap()
}

#[test]
fn closed_schema_and_canonical_identity_digest_contracts() {
    let good = manifest(1, vec![entry("tenant-a", 1, 1)]);
    assert!(compile(good.to_string().as_bytes()).is_ok());
    for (field, value) in [
        ("schema_version", json!(2)),
        ("authority", json!("other")),
        ("catalog_generation", json!(0)),
        ("floors", json!([])),
        ("unexpected", json!(true)),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        assert!(compile(bad.to_string().as_bytes()).is_err(), "{field}");
    }
    for (field, value) in [
        ("tenant", json!(" tenant-a")),
        ("tenant", json!("x".repeat(257))),
        ("tenant", json!("tenant\n")),
        ("policy_generation", json!(0)),
        ("policy_digest", json!("00".repeat(32))),
        ("policy_digest", json!("AB".repeat(32))),
        ("policy_digest", json!("a".repeat(63))),
        ("actor", json!("forged")),
    ] {
        let mut bad = good.clone();
        bad["floors"][0][field] = value;
        assert!(compile(bad.to_string().as_bytes()).is_err(), "{field}");
    }
    let mut duplicate = good.clone();
    duplicate["floors"]
        .as_array_mut()
        .unwrap()
        .push(entry("tenant-a", 2, 2));
    assert!(compile(duplicate.to_string().as_bytes()).is_err());
    let duplicate_key = good.to_string().replacen(
        "\"catalog_generation\":1",
        "\"catalog_generation\":1,\"catalog_generation\":2",
        1,
    );
    assert!(compile(duplicate_key.as_bytes()).is_err());
    assert!(compile(b"{} true").is_err());
}

#[test]
fn exact_source_and_tenant_caps_are_enforced() {
    let mut bytes = manifest(1, vec![entry("tenant-a", 1, 1)])
        .to_string()
        .into_bytes();
    bytes.resize(MAXIMUM_SOURCE_BYTES, b' ');
    assert!(compile(&bytes).is_ok());
    bytes.push(b' ');
    assert!(compile(&bytes).is_err());
    let floors = (0..MAXIMUM_TENANTS)
        .map(|i| entry(&format!("tenant-{i:04}"), 1, 1))
        .collect();
    let mut doc = manifest(1, floors);
    assert!(compile(doc.to_string().as_bytes()).is_ok());
    doc["floors"]
        .as_array_mut()
        .unwrap()
        .push(entry("tenant-extra", 1, 1));
    assert!(compile(doc.to_string().as_bytes()).is_err());
}

#[test]
fn semantic_sorting_and_every_tenant_succession_are_mandatory() {
    let a = entry("tenant-a", 3, 3);
    let b = entry("tenant-b", 8, 8);
    let current = compile(
        manifest(5, vec![a.clone(), b.clone()])
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    let reordered = compile(
        manifest(5, vec![b.clone(), a.clone()])
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    assert_eq!(current.digest, reordered.digest);
    current.validate_successor(&reordered).unwrap();
    for (generation, floors) in [
        (4, vec![a.clone(), b.clone()]),
        (5, vec![entry("tenant-a", 4, 4), b.clone()]),
        (6, vec![a.clone()]),
        (6, vec![entry("tenant-a", 2, 2), b.clone()]),
        (6, vec![entry("tenant-a", 3, 4), b.clone()]),
    ] {
        let candidate = compile(manifest(generation, floors).to_string().as_bytes()).unwrap();
        assert_eq!(
            current.validate_successor(&candidate),
            Err(FloorError::SuccessionRejected)
        );
    }
    let next = compile(
        manifest(6, vec![entry("tenant-a", 4, 4), b, entry("tenant-c", 1, 1)])
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    current.validate_successor(&next).unwrap();
}

#[test]
fn refresh_failure_recovery_and_update_do_not_resurrect_old_receipts() {
    let (_temp, db, source) = fixture();
    let provider = open(&source, &db);
    let initial = provider.current_floor("tenant-a", until()).unwrap();
    provider.refresh(until()).unwrap();
    provider
        .verify_current("tenant-a", &initial, until())
        .unwrap();
    write(&source, b"{bad");
    assert!(provider.refresh(until()).is_err());
    assert_eq!(
        provider.current_floor("tenant-a", until()),
        Err(FloorError::Unavailable)
    );
    assert!(
        provider
            .verify_current("tenant-a", &initial, until())
            .is_err()
    );
    write(
        &source,
        manifest(1, vec![entry("tenant-a", 1, 1)])
            .to_string()
            .as_bytes(),
    );
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider.verify_current("tenant-a", &initial, until()),
        Err(FloorError::Changed)
    );
    let recovered = provider.current_floor("tenant-a", until()).unwrap();
    write(
        &source,
        manifest(2, vec![entry("tenant-a", 2, 2)])
            .to_string()
            .as_bytes(),
    );
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider.verify_current("tenant-a", &recovered, until()),
        Err(FloorError::Changed)
    );
    // Even a higher catalog revision cannot lower a remembered tenant floor.
    write(
        &source,
        manifest(3, vec![entry("tenant-a", 1, 1)])
            .to_string()
            .as_bytes(),
    );
    assert_eq!(
        provider.refresh(until()),
        Err(FloorError::SuccessionRejected)
    );
    write(
        &source,
        manifest(2, vec![entry("tenant-a", 2, 2)])
            .to_string()
            .as_bytes(),
    );
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider
            .current_floor("tenant-a", until())
            .unwrap()
            .policy_generation,
        2
    );
}

#[test]
fn private_source_missing_tenant_and_no_request_path_io() {
    let (_temp, db, source) = fixture();
    let provider = open(&source, &db);
    assert_eq!(
        provider.current_floor("missing", until()),
        Err(FloorError::TenantUnavailable)
    );
    assert_eq!(
        provider.current_floor(" bad", until()),
        Err(FloorError::InvalidConfiguration)
    );
    fs::remove_file(&source).unwrap();
    // The request port is explicitly an immutable cached read, not a hidden
    // stat/read/network call. The host refresh detects disappearance.
    provider.current_floor("tenant-a", until()).unwrap();
    assert_eq!(
        provider.refresh(until()),
        Err(FloorError::SourceUnavailable)
    );
    assert!(provider.current_floor("tenant-a", until()).is_err());
}

#[test]
fn freshness_and_absolute_deadline_cannot_be_extended_by_same_refresh() {
    let (_temp, db, source) = fixture();
    let provider = PrivateFilePolicyFloors::open(
        &source,
        &db,
        "control-a",
        budget(),
        Duration::from_millis(10),
        until(),
    )
    .unwrap();
    let first = provider.current_floor("tenant-a", until()).unwrap();
    std::thread::sleep(Duration::from_millis(15));
    assert_eq!(
        provider.current_floor("tenant-a", until()),
        Err(FloorError::Unavailable)
    );
    provider.refresh(until()).unwrap();
    assert_eq!(
        provider.verify_current("tenant-a", &first, until()),
        Err(FloorError::Unavailable)
    );
    assert_eq!(
        provider.current_floor("tenant-a", Instant::now()),
        Err(FloorError::DeadlineExceeded)
    );
    assert_eq!(
        provider.refresh(Instant::now()),
        Err(FloorError::DeadlineExceeded)
    );
    assert!(provider.current_floor("tenant-a", until()).is_err());
}

#[test]
fn reservations_precede_source_read_and_return_on_drop() {
    let (_temp, db, source) = fixture();
    let memory = budget();
    let provider = PrivateFilePolicyFloors::open(
        &source,
        &db,
        "control-a",
        memory.clone(),
        MAXIMUM_FRESHNESS,
        until(),
    )
    .unwrap();
    assert_eq!(memory.usage().used, manifest::RETAINED_BYTES + 64 * 1024);
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert_eq!(
        provider.refresh(until()),
        Err(FloorError::MemoryBudgetExceeded)
    );
    assert_eq!(
        provider.current_floor("tenant-a", until()),
        Err(FloorError::Unavailable)
    );
    drop(held);
    provider.refresh(until()).unwrap();
    drop(provider);
    assert_eq!(memory.usage().used, 0);
    let small = SharedMemoryBudget::new(64 * 1024);
    assert!(
        PrivateFilePolicyFloors::open(
            &source,
            &db,
            "control-a",
            small.clone(),
            MAXIMUM_FRESHNESS,
            until()
        )
        .is_err()
    );
    assert_eq!(small.usage().used, 0);
}

#[test]
fn configuration_and_inside_database_sources_fail_closed() {
    let (_temp, db, source) = fixture();
    for freshness in [Duration::ZERO, MAXIMUM_FRESHNESS + Duration::from_nanos(1)] {
        assert_eq!(
            PrivateFilePolicyFloors::open(&source, &db, "control-a", budget(), freshness, until())
                .unwrap_err(),
            FloorError::InvalidConfiguration
        );
    }
    assert_eq!(
        PrivateFilePolicyFloors::open(
            Path::new("relative"),
            &db,
            "control-a",
            budget(),
            MAXIMUM_FRESHNESS,
            until()
        )
        .unwrap_err(),
        FloorError::InvalidConfiguration
    );
    let inside = db.join("floor.json");
    write(&inside, &fs::read(&source).unwrap());
    assert_eq!(
        PrivateFilePolicyFloors::open(
            &inside,
            &db,
            "control-a",
            budget(),
            MAXIMUM_FRESHNESS,
            until()
        )
        .unwrap_err(),
        FloorError::InsideDatabase
    );
    assert_eq!(
        PrivateFilePolicyFloors::open(
            &source,
            &db,
            "wrong-authority",
            budget(),
            MAXIMUM_FRESHNESS,
            until()
        )
        .unwrap_err(),
        FloorError::InvalidSource
    );
}

#[cfg(unix)]
#[test]
fn symlink_permission_and_parent_alias_sources_are_rejected() {
    use std::os::unix::{fs::PermissionsExt, fs::symlink};
    let (temp, db, source) = fixture();
    let provider = open(&source, &db);
    fs::set_permissions(&source, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        provider.refresh(until()),
        Err(FloorError::SourceUnavailable)
    );
    fs::set_permissions(&source, fs::Permissions::from_mode(0o400)).unwrap();
    provider.refresh(until()).unwrap();
    let alias = temp.path().join("alias.json");
    symlink(&source, &alias).unwrap();
    assert_eq!(
        PrivateFilePolicyFloors::open(
            &alias,
            &db,
            "control-a",
            budget(),
            MAXIMUM_FRESHNESS,
            until()
        )
        .unwrap_err(),
        FloorError::SourceUnavailable
    );
    let inside = db.join("floor.json");
    write(&inside, &fs::read(&source).unwrap());
    let parent = temp.path().join("alias-db");
    symlink(&db, &parent).unwrap();
    assert_eq!(
        PrivateFilePolicyFloors::open(
            &parent.join("floor.json"),
            &db,
            "control-a",
            budget(),
            MAXIMUM_FRESHNESS,
            until()
        )
        .unwrap_err(),
        FloorError::InsideDatabase
    );
}

#[test]
fn debug_and_errors_do_not_expose_control_path_tenant_or_digest() {
    let (_temp, db, source) = fixture();
    let provider = open(&source, &db);
    let receipt = provider.current_floor("tenant-a", until()).unwrap();
    for text in [
        format!("{provider:?}"),
        format!("{receipt:?}"),
        FloorError::SourceUnavailable.to_string(),
    ] {
        assert!(!text.contains("tenant-a"));
        assert!(!text.contains("floor.json"));
        assert!(!text.contains(&"01".repeat(32)));
    }
}

#[test]
fn source_file_exact_byte_boundary_and_growth_rejection() {
    let (_temp, db, source) = fixture();
    let mut bytes = fs::read(&source).unwrap();
    bytes.resize(MAXIMUM_SOURCE_BYTES, b' ');
    write(&source, &bytes);
    let provider = open(&source, &db);
    let initial = provider.current_floor("tenant-a", until()).unwrap();
    bytes.push(b' ');
    write(&source, &bytes);
    assert_eq!(
        provider.refresh(until()),
        Err(FloorError::SourceUnavailable)
    );
    assert!(
        provider
            .verify_current("tenant-a", &initial, until())
            .is_err()
    );
}

#[test]
fn malformed_provider_receipts_cannot_bypass_freshness_or_generation() {
    let (_temp, db, source) = fixture();
    let provider = open(&source, &db);
    let good = provider.current_floor("tenant-a", until()).unwrap();
    for field in 0..7 {
        let mut bad = good;
        match field {
            0 => bad.catalog_generation = 0,
            1 => bad.catalog_digest = [0; 32],
            2 => bad.policy_generation = 0,
            3 => bad.policy_digest = [0; 32],
            4 => bad.invalidation_epoch = u64::MAX,
            5 => bad.valid_until = Instant::now(),
            _ => bad.valid_until = Instant::now() + Duration::from_secs(31),
        }
        assert_eq!(bad.validate(), Err(FloorError::Unavailable));
        assert_eq!(
            provider.verify_current("tenant-a", &bad, until()),
            Err(FloorError::Unavailable)
        );
    }
}

#[test]
fn concurrent_cached_readers_observe_one_complete_catalog() {
    use std::sync::{Arc, Barrier};
    let (_temp, db, source) = fixture();
    let provider = Arc::new(open(&source, &db));
    let start = Arc::new(Barrier::new(5));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let provider = provider.clone();
            let start = start.clone();
            scope.spawn(move || {
                start.wait();
                for _ in 0..256 {
                    let floor = provider.current_floor("tenant-a", until()).unwrap();
                    assert_eq!(floor.policy_generation, floor.catalog_generation);
                    assert_eq!(floor.policy_digest, [floor.policy_generation as u8; 32]);
                    std::thread::yield_now();
                }
            });
        }
        start.wait();
        for generation in 2..=8 {
            write(
                &source,
                manifest(
                    generation,
                    vec![entry("tenant-a", generation, generation as u8)],
                )
                .to_string()
                .as_bytes(),
            );
            provider.refresh(until()).unwrap();
        }
    });
    assert_eq!(
        provider
            .current_floor("tenant-a", until())
            .unwrap()
            .policy_generation,
        8
    );
}
