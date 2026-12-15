use super::*;
use std::path::PathBuf;

struct SourceCycleDuringAuthentication {
    inner: SharedAuthorizer,
    source: Arc<DirectorySecurityAnchors>,
    head: PathBuf,
    countdown: AtomicU64,
}
impl std::fmt::Debug for SourceCycleDuringAuthentication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SourceCycleDuringAuthentication([REDACTED])")
    }
}
impl AuthorizationProvider for SourceCycleDuringAuthentication {
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now: u64,
    ) -> std::result::Result<AuthorizedPrincipal, AuthorizationDenial> {
        let principal = self.inner.authorize(credential, context, now)?;
        if self
            .countdown
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            == Ok(1)
        {
            // Separate actual source writer, outside the reader's scoped I/O.
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let saved = self.head.with_extension("saved");
                        fs::rename(&self.head, &saved).unwrap();
                        let mut work = ResourceBudget::new(
                            65_536,
                            256 * 1024 * 1024,
                            Deadline::after(Duration::from_secs(30)),
                        );
                        assert!(self.source.refresh_tenant("tenant-a", &mut work).is_err());
                        fs::rename(&saved, &self.head).unwrap();
                        self.source.refresh_tenant("tenant-a", &mut work).unwrap();
                    })
                    .join()
                    .unwrap()
            });
        }
        Ok(principal)
    }
    fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.inner.query_identity_epoch()
    }
}

#[test]
fn source_failure_same_head_recovery_during_final_identity_check_cannot_release_result() {
    let f = fixture();
    let head = fs::read_dir(f._root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let provider = Arc::new(SourceCycleDuringAuthentication {
        inner: keys(7),
        source: f.source.clone(),
        head,
        countdown: AtomicU64::new(0),
    });
    let mut context = authenticated(&f, provider.clone()).unwrap();
    let result =
        f.db.resource_with_security_context(&mut context, &target("labeled"))
            .unwrap();
    assert!(result.value(&f.db).is_ok());
    // Witness verification authenticates twice. Fail/recover after its second
    // actual authentication, after the first source floor check already passed.
    provider.countdown.store(2, Ordering::Release);
    assert!(result.value(&f.db).is_err());
    assert_eq!(provider.countdown.load(Ordering::Acquire), 0);
    assert!(result.value(&f.db).is_err());
    let mut fresh = authenticated(&f, provider).unwrap();
    assert!(
        f.db.resource_with_security_context(&mut fresh, &target("labeled"))
            .is_ok()
    );
}
