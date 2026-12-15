use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use cognivium_auth_token::SignatureAlgorithmRegistry;
use serde_json::json;

use super::*;

const ISSUER: &str = "https://identity.example/tenant";
const PUBLIC_X: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn registry() -> SignatureAlgorithmRegistry {
    SignatureAlgorithmRegistry::production().unwrap()
}

fn persistent_temp() -> tempfile::TempDir {
    let parent = std::env::current_dir()
        .unwrap()
        .join("target/oidc-cache-unit");
    fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

fn configuration(cache: &Path, epoch: u64, capability: &str) -> OidcConfig {
    let source = json!({
        "format": "cognivium.authorization-oidc.v1",
        "policy_epoch": epoch,
        "refresh": {
            "minimum_seconds": 30,
            "maximum_seconds": 300,
            "stale_if_error_seconds": 3600,
            "connect_timeout_millis": 1000,
            "request_timeout_millis": 5000,
            "failure_backoff_initial_millis": 500,
            "failure_backoff_maximum_seconds": 60,
            "failure_jitter_percent": 20,
            "maximum_parallel_fetches": 4
        },
        "network": {
            "address_scope": "public",
            "cache_directory": cache.to_str().unwrap()
        },
        "issuers": [{
            "issuer": ISSUER,
            "audiences": ["cognivium"],
            "algorithms": ["EdDSA"],
            "maximum_lifetime_seconds": 300,
            "clock_skew_seconds": 10,
            "capability_ceiling": [capability],
            "workspace_required": true,
            "purpose_required": true
        }]
    });
    OidcConfig::from_json(&serde_json::to_vec(&source).unwrap(), &registry()).unwrap()
}

fn material(kid: &str) -> CachedIssuer {
    let discovery = serde_json::to_vec(&json!({
        "issuer": ISSUER,
        "jwks_uri": "https://identity.example/keys"
    }))
    .unwrap();
    let jwks = serde_json::to_vec(&json!({
        "keys": [{
            "kty": "OKP",
            "crv": "Ed25519",
            "alg": "EdDSA",
            "kid": kid,
            "use": "sig",
            "key_ops": ["verify"],
            "x": PUBLIC_X
        }]
    }))
    .unwrap();
    CachedIssuer::new(
        ISSUER,
        discovery,
        jwks,
        Some(format!(r#""discovery-{kid}""#)),
        Some(format!(r#"W/"jwks-{kid}""#)),
    )
    .unwrap()
}

fn reopen(path: &Path) -> CacheStore {
    CacheStore::open_or_create(path).unwrap()
}

#[test]
fn cache_publishes_reopens_restores_and_allocates_monotonic_generations() {
    let root = persistent_temp();
    let cache_path = root.path().join("cache");
    let config = configuration(&cache_path, 17, "resource.read");
    let algorithms = registry();
    let mut store = CacheStore::open_or_create(&cache_path).unwrap();
    assert!(store.current().is_none());

    let initial =
        prepare_cache_record(&config, None, vec![material("first")], 1_000, &algorithms).unwrap();
    assert_eq!(initial.record().sequence(), 1);
    assert_eq!(initial.record().policy_generation(), 17);
    store.publish(initial.record()).unwrap();
    assert!(initial.trust().snapshot().issuer(ISSUER).is_some());
    drop(store);

    let mut store = reopen(&cache_path);
    let restored = store
        .current()
        .unwrap()
        .restore(&config, 1_001, &algorithms)
        .unwrap();
    assert_eq!(restored.snapshot().policy_generation(), 17);
    let same = prepare_cache_record(
        &config,
        store.current(),
        vec![material("first")],
        1_100,
        &algorithms,
    )
    .unwrap();
    assert_eq!(same.record().sequence(), 2);
    assert_eq!(same.record().policy_generation(), 17);
    store.publish(same.record()).unwrap();

    let changed = prepare_cache_record(
        &config,
        store.current(),
        vec![material("second")],
        1_200,
        &algorithms,
    )
    .unwrap();
    assert_eq!(changed.record().sequence(), 3);
    assert_eq!(changed.record().policy_generation(), 18);
    store.publish(changed.record()).unwrap();
    drop(store);

    let store = reopen(&cache_path);
    assert_eq!(store.current().unwrap().sequence(), 3);
    assert_eq!(store.current().unwrap().policy_generation(), 18);
    assert!(format!("{store:?}").contains("[REDACTED]"));
    assert!(!format!("{store:?}").contains(cache_path.to_str().unwrap()));
    assert!(!format!("{:?}", store.current().unwrap()).contains(ISSUER));
}

#[test]
fn policy_epoch_clock_and_staleness_rules_fail_closed() {
    let root = persistent_temp();
    let cache_path = root.path().join("cache");
    let first = configuration(&cache_path, 17, "resource.read");
    let algorithms = registry();
    let initial =
        prepare_cache_record(&first, None, vec![material("first")], 10_000, &algorithms).unwrap();

    let changed_same_epoch = configuration(&cache_path, 17, "resource.write");
    assert!(
        prepare_cache_record(
            &changed_same_epoch,
            Some(initial.record()),
            vec![material("first")],
            10_001,
            &algorithms,
        )
        .is_err()
    );
    assert!(
        prepare_cache_record(
            &first,
            Some(initial.record()),
            vec![material("first")],
            9_999,
            &algorithms,
        )
        .is_err()
    );

    let changed_new_epoch = configuration(&cache_path, 50, "resource.write");
    let next = prepare_cache_record(
        &changed_new_epoch,
        Some(initial.record()),
        vec![material("first")],
        10_001,
        &algorithms,
    )
    .unwrap();
    assert_eq!(next.record().policy_generation(), 50);
    assert!(
        initial
            .record()
            .restore(&first, 9_999, &algorithms)
            .is_err()
    );
    assert!(
        initial
            .record()
            .restore(&first, 13_600, &algorithms)
            .is_err()
    );
    assert!(
        initial
            .record()
            .restore(&first, 13_601, &algorithms)
            .is_err()
    );
    assert!(
        initial
            .record()
            .restore(&changed_new_epoch, 10_001, &algorithms)
            .is_err()
    );
}

#[test]
fn classified_restore_keeps_stale_material_in_an_unavailable_only_type() {
    let root = persistent_temp();
    let cache_path = root.path().join("cache");
    let config = configuration(&cache_path, 17, "resource.read");
    let algorithms = registry();
    let prepared =
        prepare_cache_record(&config, None, vec![material("first")], 10_000, &algorithms).unwrap();

    assert!(matches!(
        prepared
            .record()
            .restore_classified(&config, 13_599, &algorithms)
            .unwrap(),
        CacheTrustState::Fresh(_)
    ));
    let stale = match prepared
        .record()
        .restore_classified(&config, 13_600, &algorithms)
        .unwrap()
    {
        CacheTrustState::Stale(value) => value,
        CacheTrustState::Fresh(_) => panic!("stale boundary was classified as fresh"),
    };
    assert_eq!(
        stale
            .into_snapshot_for_unavailable_authorizer()
            .policy_generation(),
        17
    );
    assert!(
        prepared
            .record()
            .restore_classified(&config, 9_999, &algorithms)
            .is_err()
    );
}

#[test]
fn lock_permissions_unknown_entries_and_stale_staging_are_enforced() {
    let root = persistent_temp();
    let cache_path = root.path().join("cache");
    let store = CacheStore::open_or_create(&cache_path).unwrap();
    assert!(CacheStore::open_or_create(&cache_path).is_err());
    drop(store);

    let staging = cache_path.join(STAGING_FILE);
    fs::write(&staging, b"partial").unwrap();
    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600)).unwrap();
    let store = reopen(&cache_path);
    assert!(!staging.exists());
    drop(store);

    let unknown = cache_path.join("unknown");
    fs::write(&unknown, b"x").unwrap();
    fs::set_permissions(&unknown, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(CacheStore::open_or_create(&cache_path).is_err());
    fs::remove_file(&unknown).unwrap();

    fs::set_permissions(&cache_path, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(CacheStore::open_or_create(&cache_path).is_err());
}

#[test]
fn tamper_and_missing_side_of_established_chain_do_not_roll_back() {
    let root = persistent_temp();
    let cache_path = root.path().join("cache");
    let config = configuration(&cache_path, 17, "resource.read");
    let algorithms = registry();
    let mut store = CacheStore::open_or_create(&cache_path).unwrap();
    let first =
        prepare_cache_record(&config, None, vec![material("first")], 1_000, &algorithms).unwrap();
    store.publish(first.record()).unwrap();
    let second = prepare_cache_record(
        &config,
        store.current(),
        vec![material("first")],
        1_100,
        &algorithms,
    )
    .unwrap();
    store.publish(second.record()).unwrap();
    drop(store);

    let older = cache_path.join(SLOT_FILES[1]);
    fs::remove_file(&older).unwrap();
    assert!(CacheStore::open_or_create(&cache_path).is_err());

    let clean_root = persistent_temp();
    let clean_cache = clean_root.path().join("cache");
    let clean_config = configuration(&clean_cache, 17, "resource.read");
    let mut store = CacheStore::open_or_create(&clean_cache).unwrap();
    let record = prepare_cache_record(
        &clean_config,
        None,
        vec![material("first")],
        1_000,
        &algorithms,
    )
    .unwrap();
    store.publish(record.record()).unwrap();
    drop(store);
    let slot = clean_cache.join(SLOT_FILES[1]);
    let mut bytes = fs::read(&slot).unwrap();
    let index = bytes.len() / 2;
    bytes[index] ^= 1;
    fs::write(&slot, bytes).unwrap();
    fs::set_permissions(&slot, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(CacheStore::open_or_create(&clean_cache).is_err());
}

#[test]
fn every_publication_cut_reopens_to_old_or_durable_successor() {
    let points = [
        CachePublishPoint::StagingCreated,
        CachePublishPoint::StagingWritten,
        CachePublishPoint::StagingSynchronized,
        CachePublishPoint::ReadbackVerified,
        CachePublishPoint::SlotReplaced,
        CachePublishPoint::DirectorySynchronized,
    ];
    for point in points {
        let root = persistent_temp();
        let cache_path = root.path().join("cache");
        let config = configuration(&cache_path, 17, "resource.read");
        let algorithms = registry();
        let mut store = CacheStore::open_or_create(&cache_path).unwrap();
        let first =
            prepare_cache_record(&config, None, vec![material("first")], 1_000, &algorithms)
                .unwrap();
        store.publish(first.record()).unwrap();
        let second = prepare_cache_record(
            &config,
            store.current(),
            vec![material("second")],
            1_100,
            &algorithms,
        )
        .unwrap();
        let error = store
            .publish_with_hook(second.record(), |actual| {
                if actual == point {
                    Err(cache("injected cache publication stop"))
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert_eq!(error.kind(), crate::OidcErrorKind::Cache);
        drop(store);

        let reopened = reopen(&cache_path);
        let expected = if matches!(
            point,
            CachePublishPoint::SlotReplaced | CachePublishPoint::DirectorySynchronized
        ) {
            second.record()
        } else {
            first.record()
        };
        assert_eq!(reopened.current(), Some(expected));
        assert!(!cache_path.join(STAGING_FILE).exists());
    }
}

#[test]
fn candidates_reject_invalid_etags_material_sets_and_private_keys() {
    assert!(
        CachedIssuer::new(
            ISSUER,
            b"{}".to_vec(),
            b"{}".to_vec(),
            Some("not-an-etag".into()),
            None,
        )
        .is_err()
    );
    let root = persistent_temp();
    let cache_path = root.path().join("cache");
    let config = configuration(&cache_path, 17, "resource.read");
    let algorithms = registry();
    assert!(prepare_cache_record(&config, None, Vec::new(), 1_000, &algorithms).is_err());

    let mut private: serde_json::Value = serde_json::from_slice(material("first").jwks()).unwrap();
    private["keys"][0]["d"] = json!(PUBLIC_X);
    let invalid = CachedIssuer::new(
        ISSUER,
        material("first").discovery().to_vec(),
        serde_json::to_vec(&private).unwrap(),
        None,
        None,
    )
    .unwrap();
    assert!(prepare_cache_record(&config, None, vec![invalid], 1_000, &algorithms).is_err());
}

#[test]
fn cache_path_must_be_absolute_and_real() {
    assert!(CacheStore::open_or_create(Path::new("relative")).is_err());
    assert!(CacheStore::open_or_create(Path::new("/")).is_err());
    let root = persistent_temp();
    let file = root.path().join("file");
    fs::write(&file, b"x").unwrap();
    assert!(CacheStore::open_or_create(&file).is_err());

    let alias = root.path().join("alias");
    let target = root.path().join("target");
    fs::create_dir(&target).unwrap();
    std::os::unix::fs::symlink(&target, &alias).unwrap();
    assert!(CacheStore::open_or_create(&alias).is_err());
}
