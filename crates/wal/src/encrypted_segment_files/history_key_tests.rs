// Real owner/key epochs, not synthetic dependency counters.
struct HistoryKeyProvider;
impl KeyProvider for HistoryKeyProvider {
    fn generate_data_key(
        &self,
        key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if ![KEY, "wal-history-a", "wal-history-b"].contains(&key_id) {
            return Err(KeyProviderError::AccessDenied);
        }
        let mut key = [0_u8; 32];
        getrandom::fill(&mut key).map_err(|_| KeyProviderError::Unavailable)?;
        GeneratedDataKey::new(key_id.to_owned(), key.to_vec(), Zeroizing::new(key))
    }
    fn decrypt_data_key(
        &self,
        key_id: &str,
        wrapped: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if ![KEY, "wal-history-a", "wal-history-b"].contains(&key_id) || wrapped.len() != 32 {
            return Err(KeyProviderError::AccessDenied);
        }
        let mut key = [0_u8; 32];
        key.copy_from_slice(wrapped);
        Ok(Zeroizing::new(key))
    }
}

#[test]
fn history_lease_multiple_real_old_keys_remain_counted_once_until_last_snapshot_release() {
    let (root, config, governor, memory, _) = fixture();
    let root = RetainedControlConsumerRoot(Some(root));
    write_runtime_root(root.path());
    let provider = Arc::new(HistoryKeyProvider);
    let resources = |active: &str, historical: &[&str]| {
        let mut r = runtime_resources(
            config.clone(),
            governor.clone(),
            memory.clone(),
            provider.clone(),
        );
        r.root.key_id = active.to_owned();
        r.root.historical_key_ids = historical.iter().map(|s| (*s).to_owned()).collect();
        r
    };
    let mut a = crate::EncryptedWalRuntime::initialize_empty(
        root.path(),
        resources("wal-history-a", &[]),
        Hooks::default(),
    )
    .unwrap();
    a.append(b"key a").unwrap();
    a.rotate().unwrap();
    drop(a);
    let (mut b, _) = crate::EncryptedWalRuntime::open_existing(
        root.path(),
        resources("wal-history-b", &["wal-history-a"]),
        Hooks::default(),
        |_| Ok(()),
    )
    .unwrap();
    b.append(b"key b").unwrap();
    b.rotate().unwrap();
    drop(b);
    let (mut runtime, _) = crate::EncryptedWalRuntime::open_existing(
        root.path(),
        resources(KEY, &["wal-history-a", "wal-history-b"]),
        Hooks::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(
        runtime
            .key_dependency_snapshot()
            .unwrap()
            .historical_objects,
        4
    );
    let a = runtime.capture_history_lease().unwrap();
    let plan = runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Advance)
        .unwrap();
    let anchor = planned_anchor(plan.frozen_head(), "multi-key-prefix");
    runtime.append(b"new-key suffix").unwrap();
    runtime.rotate().unwrap();
    let b = runtime.capture_history_lease().unwrap();
    assert_eq!((a.head(), b.head()), (2, 3));
    let prepared = runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    let retirement = runtime
        .publish_prepared_retention_with_retirement(&plan, &anchor, prepared)
        .unwrap();
    assert_eq!(
        runtime
            .key_dependency_snapshot()
            .unwrap()
            .historical_objects,
        4
    );
    assert!(
        !runtime
            .key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
    let c = runtime.capture_history_lease().unwrap();
    assert_eq!(
        runtime
            .key_dependency_snapshot()
            .unwrap()
            .historical_objects,
        4
    );
    drop(b);
    assert_eq!(
        runtime
            .key_dependency_snapshot()
            .unwrap()
            .historical_objects,
        4
    );
    drop(a);
    assert_eq!(
        runtime
            .key_dependency_snapshot()
            .unwrap()
            .historical_objects,
        0
    );
    assert!(
        runtime
            .key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
    let report = retirement.reclaim().unwrap();
    assert_eq!((report.deleted_segments, report.deleted_witnesses), (2, 2));
    // The new interval also conservatively retains numeric gaps; it must not
    // revive either retired historical key as a dependency.
    drop(c);
    assert_eq!(retirement.reclaim().unwrap().pending_files, 0);
    assert_eq!(runtime.append(b"normal writer").unwrap(), 4);
    drop(retirement);
    drop(runtime);
    assert_eq!(memory.snapshot().memory.used, 0);
}
