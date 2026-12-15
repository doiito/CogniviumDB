#[test]
fn optional_deadline_prepared_publication_cannot_discard_or_extend_original_expiry() {
    for later_caller_deadline in [false, true] {
        let mut f = AppendPreflightFixture::new(Hooks::default());
        f.fill();
        let used = f.memory.snapshot().memory.used;
        let original = Deadline::after(std::time::Duration::from_secs(2));
        let prepared = f
            .runtime
            .capture_prepared_freeze()
            .unwrap()
            .unwrap()
            .prepare_until(original)
            .unwrap();
        std::thread::sleep(original.remaining());
        let before = f.files();
        let calls = (
            f.provider.generates.load(Ordering::SeqCst),
            f.provider.decrypts.load(Ordering::SeqCst),
        );
        let result = if later_caller_deadline {
            f.runtime.publish_prepared_freeze_until(
                prepared,
                Deadline::after(std::time::Duration::from_secs(30)),
            )
        } else {
            f.runtime.publish_prepared_freeze(prepared)
        };
        let error = result.expect_err("original prepared deadline must survive every publisher");
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(f.runtime.head(), 1);
        assert!(!f.runtime.is_fenced());
        assert_eq!(f.files(), before);
        assert_eq!(f.memory.snapshot().memory.used, used);
        assert_eq!(
            (
                f.provider.generates.load(Ordering::SeqCst),
                f.provider.decrypts.load(Ordering::SeqCst),
            ),
            calls
        );
        assert_eq!(f.runtime.append(b"original-request-retry").unwrap(), 2);
        assert_eq!(
            f.records(),
            [(1, vec![0xA5; 1024]), (2, b"original-request-retry".to_vec())]
        );
    }
}

#[test]
fn optional_deadline_authentication_and_local_publication_recover_without_provider_calls() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let used = f.memory.snapshot().memory.used;
    let ready = f
        .runtime
        .capture_append_rotation(4)
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    f.runtime.publish_authenticated_freeze(ready).unwrap();
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.runtime.head(), 1);
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.runtime.append_without_rotation(b"next").unwrap(), 2);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, b"next".to_vec())]);
}

#[test]
fn optional_deadline_authentication_retains_expired_preparation_endpoint() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let used = f.memory.snapshot().memory.used;
    let original = Deadline::after(std::time::Duration::from_secs(2));
    let prepared = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare_until(original)
        .unwrap();
    std::thread::sleep(original.remaining());
    let before = f.files();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        prepared.authenticate_parent().unwrap_err().code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.files(), before);
    assert_eq!(f.runtime.head(), 1);
    assert!(!f.runtime.is_fenced());
}

#[test]
fn optional_deadline_publication_retains_authentication_and_preparation_endpoints() {
    for deadline_at_preparation in [false, true] {
        let mut f = AppendPreflightFixture::new(Hooks::default());
        f.fill();
        let used = f.memory.snapshot().memory.used;
        let original = Deadline::after(std::time::Duration::from_secs(2));
        let request = f.runtime.capture_prepared_freeze().unwrap().unwrap();
        let ready = if deadline_at_preparation {
            request
                .prepare_until(original)
                .unwrap()
                .authenticate_parent()
                .unwrap()
        } else {
            request
                .prepare()
                .unwrap()
                .authenticate_parent_until(original)
                .unwrap()
        };
        std::thread::sleep(original.remaining());
        let before = f.files();
        f.provider.forbid_calls.store(true, Ordering::SeqCst);
        assert_eq!(
            f.runtime.publish_authenticated_freeze(ready).unwrap_err().code,
            "IO_ADMISSION_TIMEOUT"
        );
        assert_eq!(f.memory.snapshot().memory.used, used);
        assert_eq!(f.files(), before);
        assert_eq!(f.runtime.head(), 1);
        assert!(!f.runtime.is_fenced());
    }
}

#[test]
fn optional_deadline_stale_foreign_and_cancelled_authorities_preserve_live_parents() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let used = f.memory.snapshot().memory.used;
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    drop(ready);
    assert_eq!(f.memory.snapshot().memory.used, used);
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    let mut foreign = AppendPreflightFixture::new(Hooks::default());
    foreign.fill();
    let foreign_before = foreign.files();
    foreign.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        foreign.runtime.publish_authenticated_freeze(ready).unwrap_err().code,
        "ENCRYPTED_WAL_FREEZE_STALE"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(foreign.files(), foreign_before);
    assert!(!foreign.runtime.is_fenced());
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    assert_eq!(f.runtime.append(b"concurrent").unwrap(), 2);
    let used_after_commit = f.memory.snapshot().memory.used;
    let before = f.files();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        f.runtime.publish_authenticated_freeze(ready).unwrap_err().code,
        "ENCRYPTED_WAL_FREEZE_STALE"
    );
    assert!(f.memory.snapshot().memory.used < used_after_commit);
    assert_eq!(f.files(), before);
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.runtime.append_without_rotation(b"still-live").unwrap(), 3);
    assert_eq!(
        f.records(),
        [
            (1, vec![0xA5; 1024]),
            (2, b"concurrent".to_vec()),
            (3, b"still-live".to_vec())
        ]
    );
}
